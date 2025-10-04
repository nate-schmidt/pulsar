/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.client.api;

import io.netty.channel.EventLoopGroup;
import io.netty.resolver.AddressResolver;
import io.netty.util.Timer;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.pulsar.common.classification.InterfaceAudience;
import org.apache.pulsar.common.classification.InterfaceStability;

/**
 * Interface for shared resources that can be reused across multiple PulsarClient instances.
 * 
 * <p>This interface allows sharing of expensive resources like thread pools, DNS resolvers,
 * event loops, and timers across multiple PulsarClient instances within the same JVM,
 * reducing resource consumption and improving performance.
 * 
 * <p>Example usage:
 * 
 * <pre>{@code
 * PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder()
 *     .shareThreadPools(true)
 *     .shareDnsResolver(true)
 *     .shareEventLoop(true)
 *     .shareTimer(true)
 *     .build();
 * 
 * PulsarClient client1 = PulsarClient.builder()
 *     .serviceUrl("pulsar://localhost:6650")
 *     .sharedResources(sharedResources)
 *     .build();
 * 
 * PulsarClient client2 = PulsarClient.builder()
 *     .serviceUrl("pulsar://localhost:6651")
 *     .sharedResources(sharedResources)
 *     .build();
 * }</pre>
 * 
 * @since 3.0.0
 */
@InterfaceAudience.Public
@InterfaceStability.Evolving
public interface PulsarClientSharedResources extends AutoCloseable {

    /**
     * Get a new builder instance that can be used to configure and build a {@link PulsarClientSharedResources} instance.
     *
     * @return the {@link SharedResourcesBuilder}
     * 
     * @since 3.0.0
     */
    static SharedResourcesBuilder builder() {
        return DefaultImplementation.getDefaultImplementation().newSharedResourcesBuilder();
    }

    /**
     * Check if thread pools are shared.
     *
     * @return true if thread pools are shared, false otherwise
     */
    boolean isShareThreadPools();

    /**
     * Check if DNS resolver is shared.
     *
     * @return true if DNS resolver is shared, false otherwise
     */
    boolean isShareDnsResolver();

    /**
     * Check if event loop is shared.
     *
     * @return true if event loop is shared, false otherwise
     */
    boolean isShareEventLoop();

    /**
     * Check if timer is shared.
     *
     * @return true if timer is shared, false otherwise
     */
    boolean isShareTimer();

    /**
     * Get the shared external executor provider.
     * 
     * @return the shared external executor provider, or null if not shared
     */
    ExecutorService getSharedExternalExecutor();

    /**
     * Get the shared internal executor provider.
     * 
     * @return the shared internal executor provider, or null if not shared
     */
    ExecutorService getSharedInternalExecutor();

    /**
     * Get the shared lookup executor provider.
     * 
     * @return the shared lookup executor provider, or null if not shared
     */
    ExecutorService getSharedLookupExecutor();

    /**
     * Get the shared scheduled executor provider.
     * 
     * @return the shared scheduled executor provider, or null if not shared
     */
    ScheduledExecutorService getSharedScheduledExecutor();

    /**
     * Get the shared DNS resolver group.
     * 
     * @return the shared DNS resolver group, or null if not shared
     */
    AddressResolver<InetSocketAddress> getSharedDnsResolver();

    /**
     * Get the shared event loop group.
     * 
     * @return the shared event loop group, or null if not shared
     */
    EventLoopGroup getSharedEventLoopGroup();

    /**
     * Get the shared timer.
     * 
     * @return the shared timer, or null if not shared
     */
    Timer getSharedTimer();

    /**
     * Builder interface for configuring shared resources.
     * 
     * @since 3.0.0
     */
    @InterfaceAudience.Public
    @InterfaceStability.Evolving
    interface SharedResourcesBuilder {

        /**
         * Configure whether to share thread pools across PulsarClient instances.
         * 
         * <p>When enabled, all PulsarClient instances using this shared resources
         * will share the same thread pools for external, internal, lookup, and
         * scheduled operations.
         * 
         * @param shareThreadPools true to share thread pools, false otherwise
         * @return the builder instance
         */
        SharedResourcesBuilder shareThreadPools(boolean shareThreadPools);

        /**
         * Configure whether to share DNS resolver across PulsarClient instances.
         * 
         * <p>When enabled, all PulsarClient instances using this shared resources
         * will share the same DNS resolver and cache, improving DNS resolution
         * performance and reducing network overhead.
         * 
         * @param shareDnsResolver true to share DNS resolver, false otherwise
         * @return the builder instance
         */
        SharedResourcesBuilder shareDnsResolver(boolean shareDnsResolver);

        /**
         * Configure whether to share event loop group across PulsarClient instances.
         * 
         * <p>When enabled, all PulsarClient instances using this shared resources
         * will share the same Netty event loop group for I/O operations.
         * 
         * @param shareEventLoop true to share event loop, false otherwise
         * @return the builder instance
         */
        SharedResourcesBuilder shareEventLoop(boolean shareEventLoop);

        /**
         * Configure whether to share timer across PulsarClient instances.
         * 
         * <p>When enabled, all PulsarClient instances using this shared resources
         * will share the same timer for scheduling operations.
         * 
         * @param shareTimer true to share timer, false otherwise
         * @return the builder instance
         */
        SharedResourcesBuilder shareTimer(boolean shareTimer);

        /**
         * Configure the number of IO threads for shared resources.
         * 
         * <p>This setting only applies when sharing thread pools or event loops.
         * 
         * @param numIoThreads number of IO threads
         * @return the builder instance
         */
        SharedResourcesBuilder numIoThreads(int numIoThreads);

        /**
         * Configure the number of listener threads for shared resources.
         * 
         * <p>This setting only applies when sharing thread pools.
         * 
         * @param numListenerThreads number of listener threads
         * @return the builder instance
         */
        SharedResourcesBuilder numListenerThreads(int numListenerThreads);

        /**
         * Configure DNS settings for shared DNS resolver.
         * 
         * <p>This setting only applies when sharing DNS resolver.
         * 
         * @param dnsConfig DNS configuration
         * @return the builder instance
         */
        SharedResourcesBuilder dnsConfig(DnsConfig dnsConfig);

        /**
         * Configure whether to enable busy wait for shared event loop.
         * 
         * <p>This setting only applies when sharing event loop.
         * 
         * @param enableBusyWait true to enable busy wait, false otherwise
         * @return the builder instance
         */
        SharedResourcesBuilder enableBusyWait(boolean enableBusyWait);

        /**
         * Build the shared resources instance.
         * 
         * @return the configured shared resources instance
         */
        PulsarClientSharedResources build();
    }

    /**
     * DNS configuration for shared DNS resolver.
     * 
     * @since 3.0.0
     */
    @InterfaceAudience.Public
    @InterfaceStability.Evolving
    interface DnsConfig {

        /**
         * Get DNS server addresses.
         * 
         * @return list of DNS server addresses
         */
        java.util.List<InetSocketAddress> getDnsServerAddresses();

        /**
         * Get DNS lookup bind address.
         * 
         * @return DNS lookup bind address, or null for default
         */
        InetSocketAddress getDnsLookupBindAddress();

        /**
         * Get DNS lookup bind port.
         * 
         * @return DNS lookup bind port
         */
        int getDnsLookupBindPort();

        /**
         * Get DNS cache TTL in seconds.
         * 
         * @return DNS cache TTL in seconds
         */
        int getDnsCacheTtlSeconds();

        /**
         * Get DNS negative cache TTL in seconds.
         * 
         * @return DNS negative cache TTL in seconds
         */
        int getDnsNegativeCacheTtlSeconds();

        /**
         * Get DNS query timeout in milliseconds.
         * 
         * @return DNS query timeout in milliseconds
         */
        int getDnsQueryTimeoutMs();

        /**
         * Get DNS resolve timeout in milliseconds.
         * 
         * @return DNS resolve timeout in milliseconds
         */
        int getDnsResolveTimeoutMs();

        /**
         * Builder interface for DNS configuration.
         * 
         * @since 3.0.0
         */
        @InterfaceAudience.Public
        @InterfaceStability.Evolving
        interface Builder {

            /**
             * Set DNS server addresses.
             * 
             * @param dnsServerAddresses list of DNS server addresses
             * @return the builder instance
             */
            Builder dnsServerAddresses(java.util.List<InetSocketAddress> dnsServerAddresses);

            /**
             * Set DNS lookup bind address.
             * 
             * @param bindAddress DNS lookup bind address
             * @return the builder instance
             */
            Builder dnsLookupBindAddress(InetSocketAddress bindAddress);

            /**
             * Set DNS lookup bind port.
             * 
             * @param bindPort DNS lookup bind port
             * @return the builder instance
             */
            Builder dnsLookupBindPort(int bindPort);

            /**
             * Set DNS cache TTL in seconds.
             * 
             * @param ttlSeconds DNS cache TTL in seconds
             * @return the builder instance
             */
            Builder dnsCacheTtlSeconds(int ttlSeconds);

            /**
             * Set DNS negative cache TTL in seconds.
             * 
             * @param negativeTtlSeconds DNS negative cache TTL in seconds
             * @return the builder instance
             */
            Builder dnsNegativeCacheTtlSeconds(int negativeTtlSeconds);

            /**
             * Set DNS query timeout in milliseconds.
             * 
             * @param queryTimeoutMs DNS query timeout in milliseconds
             * @return the builder instance
             */
            Builder dnsQueryTimeoutMs(int queryTimeoutMs);

            /**
             * Set DNS resolve timeout in milliseconds.
             * 
             * @param resolveTimeoutMs DNS resolve timeout in milliseconds
             * @return the builder instance
             */
            Builder dnsResolveTimeoutMs(int resolveTimeoutMs);

            /**
             * Build the DNS configuration.
             * 
             * @return the configured DNS configuration
             */
            DnsConfig build();
        }

        /**
         * Create a new DNS configuration builder.
         * 
         * @return a new DNS configuration builder
         */
        static Builder builder() {
            return DefaultImplementation.getDefaultImplementation().newDnsConfigBuilder();
        }
    }
}
