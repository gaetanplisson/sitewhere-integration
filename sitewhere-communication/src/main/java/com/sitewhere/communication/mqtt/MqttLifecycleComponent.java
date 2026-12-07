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

import java.util.concurrent.TimeUnit;

import org.fusesource.mqtt.client.Future;
import org.fusesource.mqtt.client.FutureConnection;
import org.fusesource.mqtt.client.MQTT;

import com.sitewhere.microservice.lifecycle.TenantEngineLifecycleComponent;
import com.sitewhere.spi.SiteWhereException;
import com.sitewhere.spi.microservice.lifecycle.ILifecycleProgressMonitor;
import com.sitewhere.spi.microservice.lifecycle.LifecycleComponentType;

/**
 * Extends {@link TenantEngineLifecycleComponent} with base functionality for
 * connecting to MQTT.
 */
public class MqttLifecycleComponent extends TenantEngineLifecycleComponent {

    /** Default connection timeout in seconds */
    public static final long DEFAULT_CONNECT_TIMEOUT_SECS = 5;

    /**
     * Seconds the PUBACK of a QoS 1 PUBLISH is waited for before the connection
     * is taken as cut, as the echo-clock device (PUBACK_TIMEOUT)
     */
    public static final long DEFAULT_PUBACK_TIMEOUT_SECS = 5;

    /** Environment variable of the QoS 1 messages in flight per publisher */
    public static final String ENV_MAX_INFLIGHT = "MQTT_MAX_INFLIGHT";

    /**
     * Messages in flight without {@link #ENV_MAX_INFLIGHT}: the default of MQTT
     * (Receive Maximum of MQTT 5, bound of the 16-bit packet identifiers; MQTT
     * 3.1.1 and fusesource set no limit)
     */
    public static final int DEFAULT_MAX_INFLIGHT = 65535;

    /**
     * QoS 1 messages in flight per publisher: {@link #ENV_MAX_INFLIGHT}, else
     * {@link #DEFAULT_MAX_INFLIGHT} (1: each PUBACK waited for before the next
     * PUBLISH).
     * 
     * @return
     */
    public static int getMaxInflight() {
	String value = System.getenv(ENV_MAX_INFLIGHT);
	if (value != null && !value.trim().isEmpty()) {
	    try {
		return Math.max(1, Integer.parseInt(value.trim()));
	    } catch (NumberFormatException e) {
		// Default below.
	    }
	}
	return DEFAULT_MAX_INFLIGHT;
    }

    /** Configuration parameters */
    private IMqttConfiguration configuration;

    /** MQTT client */
    private MQTT mqtt;

    public MqttLifecycleComponent(LifecycleComponentType type, IMqttConfiguration configuration) {
	super(type);
	this.configuration = configuration;
    }

    /**
     * Gets information about the broker.
     * 
     * @return
     * @throws SiteWhereException
     */
    public String getBrokerInfo() throws SiteWhereException {
	return mqtt.getHost().toString();
    }

    /**
     * Get a {@link FutureConnection} to the MQTT broker.
     * 
     * @return
     * @throws SiteWhereException
     */
    public FutureConnection getConnection() throws SiteWhereException {
	FutureConnection connection = mqtt.futureConnection();
	try {
	    Future<Void> future = connection.connect();
	    future.await(DEFAULT_CONNECT_TIMEOUT_SECS, TimeUnit.SECONDS);
	    return connection;
	} catch (Exception e) {
	    throw new SiteWhereException("Unable to connect to MQTT broker.", e);
	}
    }

    /**
     * New {@link MqttPublisher} on the broker of the configuration (after
     * {@link #start(ILifecycleProgressMonitor)}): QoS 1, {@link #getMaxInflight()}
     * messages in flight, reconnection and publication again as the echo-clock
     * device.
     * 
     * @return
     */
    public MqttPublisher newPublisher() {
	return new MqttPublisher(mqtt, getMaxInflight());
    }

    /*
     * (non-Javadoc)
     * 
     * @see
     * com.sitewhere.server.lifecycle.LifecycleComponent#start(com.sitewhere.spi
     * .server.lifecycle.ILifecycleProgressMonitor)
     */
    @Override
    public void start(ILifecycleProgressMonitor monitor) throws SiteWhereException {
	this.mqtt = MqttConfigurer.configure(configuration);
    }

    protected IMqttConfiguration getConfiguration() {
	return configuration;
    }
}