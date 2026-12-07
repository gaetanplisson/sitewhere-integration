/**
 * Copyright © 2014-2021 The SiteWhere Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.sitewhere.communication.mqtt;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.fusesource.mqtt.client.Callback;
import org.fusesource.mqtt.client.CallbackConnection;
import org.fusesource.mqtt.client.FutureConnection;
import org.fusesource.mqtt.client.MQTT;
import org.fusesource.mqtt.client.Promise;
import org.fusesource.mqtt.client.QoS;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.sitewhere.spi.SiteWhereException;

/**
 * QoS 1 publisher with several messages in flight, recovering as the producer
 * of the echo-clock device (deploiments/iot/iot/echo-clock/iot-device.py):
 * <ul>
 * <li>at most {@link #getMaxInflight()} PUBLISH in flight: {@link #publish}
 * returns once its message is sent, and blocks only while that many wait for
 * their PUBACK;</li>
 * <li>a message without PUBACK after
 * {@link MqttLifecycleComponent#DEFAULT_PUBACK_TIMEOUT_SECS}, or an error: the
 * connection is taken as cut, killed, a new one made, and every message not
 * acknowledged published again, in order, until they are acknowledged or the
 * publisher is closed;</li>
 * <li>a connection that fails is tried again every second
 * ({@link #RECONNECT_DELAY_MS}).</li>
 * </ul>
 * The automatic (re)connections of fusesource are disabled: a connection cut
 * would otherwise keep, and send again, its messages in flight beside those
 * published again here.
 *
 * {@link #publish} and {@link #close()} from one thread at a time (the
 * connectors and the command delivery publish from a single thread); the
 * PUBACKs arrive on the dispatch threads of fusesource.
 */
public class MqttPublisher {

    /** Static logger instance */
    private static Logger LOGGER = LoggerFactory.getLogger(MqttPublisher.class);

    /** Milliseconds between two connection attempts, as echo-clock */
    public static final long RECONNECT_DELAY_MS = 1000;

    /** PUBACK timeout in nanoseconds */
    private static final long PUBACK_TIMEOUT_NS = TimeUnit.SECONDS
	    .toNanos(MqttLifecycleComponent.DEFAULT_PUBACK_TIMEOUT_SECS);

    /** MQTT client settings (copy, without automatic reconnection) */
    private final MQTT mqtt;

    /** Messages in flight at most (1: each PUBACK waited for) */
    private final int maxInflight;

    /** Messages sent and not acknowledged yet, in order of publication */
    private final Set<Pending> pending = new LinkedHashSet<>();

    /** Current connection, null when cut (guarded by this) */
    private Connection connection;

    /** Number of the current connection: answers of the previous ones ignored */
    private long generation = 0;

    /** A message of the current connection failed: connection to make again */
    private boolean failed = false;

    /** Set by {@link #close()}: no more attempts */
    private volatile boolean closed = false;

    public MqttPublisher(MQTT configured, int maxInflight) {
	this.mqtt = new MQTT(configured);
	this.mqtt.setConnectAttemptsMax(0);
	this.mqtt.setReconnectAttemptsMax(0);
	this.maxInflight = Math.max(1, maxInflight);
	LOGGER.info("MQTT publisher: QoS 1, at most " + this.maxInflight + " message(s) in flight.");
    }

    /**
     * One connection attempt (start of the component): false when it failed,
     * the next publish trying again.
     */
    public boolean tryConnect() {
	try {
	    connectOnce();
	    return true;
	} catch (Exception e) {
	    LOGGER.warn("Unable to connect to MQTT broker at " + mqtt.getHost() + " (" + e.getMessage()
		    + "), trying again on the next publish.");
	    return false;
	}
    }

    /**
     * Sends PAYLOAD to TOPIC in QoS 1, once fewer than {@link #getMaxInflight()}
     * messages wait for their PUBACK; the message is published again (on a new
     * connection) until it is acknowledged.
     *
     * @throws SiteWhereException when the publisher is closed (or the thread
     *                            interrupted) before the message is sent
     */
    public void publish(String topic, byte[] payload, boolean retain) throws SiteWhereException {
	Pending message = new Pending(topic, payload, retain);
	try {
	    while (!closed) {
		synchronized (this) {
		    if (healthy()) {
			if (pending.size() < maxInflight) {
			    pending.add(message);
			    send(message);
			    return;
			}
			// Waits for a PUBACK, a failure, or the oldest message to expire.
			waitForChange();
			continue;
		    }
		}
		recover();
	    }
	} catch (InterruptedException e) {
	    Thread.currentThread().interrupt();
	}
	throw new SiteWhereException("MQTT publisher closed before a message on " + topic + " was sent.");
    }

    /**
     * Waits (at most {@link MqttLifecycleComponent#DEFAULT_PUBACK_TIMEOUT_SECS})
     * for the messages in flight to be acknowledged, then disconnects and stops
     * any further attempt.
     */
    public void close() {
	long deadline = System.nanoTime() + PUBACK_TIMEOUT_NS;
	synchronized (this) {
	    try {
		while (!pending.isEmpty() && !failed && connection != null) {
		    long left = deadline - System.nanoTime();
		    if (left <= 0) {
			break;
		    }
		    TimeUnit.NANOSECONDS.timedWait(this, left);
		}
	    } catch (InterruptedException e) {
		Thread.currentThread().interrupt();
	    }
	    if (!pending.isEmpty()) {
		LOGGER.warn(pending.size() + " MQTT message(s) without PUBACK dropped on close.");
	    }
	}
	closed = true;
	Connection current = take();
	if (current != null) {
	    try {
		current.future.disconnect().await(MqttLifecycleComponent.DEFAULT_CONNECT_TIMEOUT_SECS, TimeUnit.SECONDS);
	    } catch (Exception e) {
		LOGGER.info("MQTT disconnection failed (" + e.getMessage() + ").");
	    }
	    kill(current);
	}
    }

    public int getMaxInflight() {
	return maxInflight;
    }

    /**
     * Connected, no failure and no message older than the PUBACK timeout
     * (guarded by this).
     */
    private boolean healthy() {
	if (connection == null || !connection.future.isConnected() || failed) {
	    return false;
	}
	long now = System.nanoTime();
	for (Pending message : pending) {
	    // The oldest first: the others were sent after it.
	    return now - message.sentAt < PUBACK_TIMEOUT_NS;
	}
	return true;
    }

    /**
     * Waits for a callback, at most until the oldest message expires (guarded by
     * this).
     */
    private void waitForChange() throws InterruptedException {
	long wait = PUBACK_TIMEOUT_NS;
	for (Pending message : pending) {
	    wait = message.sentAt + PUBACK_TIMEOUT_NS - System.nanoTime();
	    break;
	}
	if (wait > 0) {
	    TimeUnit.NANOSECONDS.timedWait(this, wait);
	}
    }

    /**
     * Connection cut: killed, made again every {@link #RECONNECT_DELAY_MS}, then
     * the messages not acknowledged published again in order. The network calls
     * outside of the lock (the callbacks take it on the dispatch threads).
     */
    private void recover() throws InterruptedException {
	int count;
	synchronized (this) {
	    count = pending.size();
	}
	LOGGER.warn("MQTT connection taken as cut (no PUBACK in time or error): a new one, " + count
		+ " message(s) published again.");
	Connection previous = take();
	if (previous != null) {
	    kill(previous);
	}
	while (!closed) {
	    try {
		connectOnce();
		break;
	    } catch (Exception e) {
		LOGGER.warn("Connection to MQTT broker at " + mqtt.getHost() + " failed (" + e.getMessage()
			+ "), trying again in 1 s.");
	    }
	    Thread.sleep(RECONNECT_DELAY_MS);
	}
	synchronized (this) {
	    if (connection != null) {
		for (Pending message : new ArrayList<>(pending)) {
		    send(message);
		}
	    }
	}
    }

    /**
     * Sends MESSAGE on the current connection (guarded by this): its PUBACK
     * removes it from the messages in flight, its failure marks the connection
     * as cut.
     */
    private void send(final Pending message) {
	final long sentOn = generation;
	message.sentAt = System.nanoTime();
	connection.future.publish(message.topic, message.payload, QoS.AT_LEAST_ONCE, message.retain)
		.then(new Callback<Void>() {
		    @Override
		    public void onSuccess(Void value) {
			synchronized (MqttPublisher.this) {
			    if (sentOn == generation) {
				pending.remove(message);
				MqttPublisher.this.notifyAll();
			    }
			}
		    }

		    @Override
		    public void onFailure(Throwable value) {
			synchronized (MqttPublisher.this) {
			    if (sentOn == generation) {
				LOGGER.warn("MQTT publish on " + message.topic + " failed (" + value + ").");
				failed = true;
				MqttPublisher.this.notifyAll();
			    }
			}
		    }
		});
    }

    /**
     * One connection attempt, which becomes the current connection; killed when
     * it fails (fusesource would keep it).
     */
    private void connectOnce() throws Exception {
	Connection fresh = new Connection(mqtt.callbackConnection());
	try {
	    fresh.future.connect().await(MqttLifecycleComponent.DEFAULT_CONNECT_TIMEOUT_SECS, TimeUnit.SECONDS);
	} catch (Exception e) {
	    kill(fresh);
	    throw e;
	}
	synchronized (this) {
	    connection = fresh;
	    generation++;
	    failed = false;
	}
	LOGGER.info("Connected to MQTT broker at " + mqtt.getHost() + ".");
    }

    /**
     * Current connection detached: the answers of its messages ignored from now.
     */
    private synchronized Connection take() {
	Connection current = connection;
	connection = null;
	generation++;
	notifyAll();
	return current;
    }

    /**
     * Connection killed, unless fusesource already closed it on a failure (its
     * transport is gone then, and kill would throw on the dispatch thread without
     * completing).
     */
    private static void kill(final Connection connection) {
	final Promise<Void> done = new Promise<Void>();
	connection.callback.getDispatchQueue().execute(new Runnable() {
	    @Override
	    public void run() {
		if (connection.callback.failure() != null) {
		    done.onSuccess(null);
		    return;
		}
		try {
		    connection.callback.kill(done);
		} catch (Throwable e) {
		    done.onFailure(e);
		}
	    }
	});
	try {
	    done.await(MqttLifecycleComponent.DEFAULT_CONNECT_TIMEOUT_SECS, TimeUnit.SECONDS);
	} catch (Exception e) {
	    LOGGER.debug("MQTT connection kill failed.", e);
	}
    }

    /** A connection: its callback API (kill, failure) and its future API */
    private static class Connection {
	final CallbackConnection callback;
	final FutureConnection future;

	Connection(CallbackConnection callback) {
	    this.callback = callback;
	    this.future = new FutureConnection(callback);
	}
    }

    /** A message sent, waiting for its PUBACK (identity: one per publish) */
    private static class Pending {
	final String topic;
	final byte[] payload;
	final boolean retain;
	long sentAt;

	Pending(String topic, byte[] payload, boolean retain) {
	    this.topic = topic;
	    this.payload = payload;
	    this.retain = retain;
	}
    }
}
