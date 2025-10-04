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
package org.apache.pulsar.client.impl;

import io.netty.channel.EventLoopGroup;
import io.netty.resolver.AddressResolver;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.util.netty.EventLoopUtil;

/**
 * Implementation of PulsarClientSharedResources.
 */
@Slf4j
@Getter
public class PulsarClientSharedResourcesImpl implements PulsarClientSharedResources {

    private final boolean shareThreadPools;
    private final boolean shareDnsResolver;
    private final boolean shareEventLoop;
    private final boolean shareTimer;

    private final ExecutorService sharedExternalExecutor;
    private final ExecutorService sharedInternalExecutor;
    private final ExecutorService sharedLookupExecutor;
    private final ScheduledExecutorService sharedScheduledExecutor;
    private final AddressResolver<InetSocketAddress> sharedDnsResolver;
    private final EventLoopGroup sharedEventLoopGroup;
    private final Timer sharedTimer;

    private final DnsResolverGroupImpl dnsResolverGroup;
    private final boolean createdEventLoopGroup;
    private final boolean createdTimer;

    private final AtomicInteger referenceCount = new AtomicInteger(0);

    public PulsarClientSharedResourcesImpl(SharedResourcesBuilderImpl builder) {
        this.shareThreadPools = builder.shareThreadPools;
        this.shareDnsResolver = builder.shareDnsResolver;
        this.shareEventLoop = builder.shareEventLoop;
        this.shareTimer = builder.shareTimer;

        // Initialize shared resources based on configuration
        if (shareThreadPools) {
            this.sharedExternalExecutor = new ExecutorProvider(builder.numListenerThreads, "pulsar-shared-external").getExecutor();
            this.sharedInternalExecutor = new ExecutorProvider(builder.numIoThreads, "pulsar-shared-internal").getExecutor();
            this.sharedLookupExecutor = new ExecutorProvider(1, "pulsar-shared-lookup").getExecutor();
            this.sharedScheduledExecutor = new ScheduledExecutorProvider(builder.numIoThreads, "pulsar-shared-scheduled").getExecutor();
        } else {
            this.sharedExternalExecutor = null;
            this.sharedInternalExecutor = null;
            this.sharedLookupExecutor = null;
            this.sharedScheduledExecutor = null;
        }

        if (shareEventLoop) {
            this.sharedEventLoopGroup = EventLoopUtil.newEventLoopGroup(builder.numIoThreads, builder.enableBusyWait,
                    new DefaultThreadFactory("pulsar-shared-eventloop"));
            this.createdEventLoopGroup = true;
        } else {
            this.sharedEventLoopGroup = null;
            this.createdEventLoopGroup = false;
        }

        if (shareDnsResolver && sharedEventLoopGroup != null) {
            this.dnsResolverGroup = new DnsResolverGroupImpl(sharedEventLoopGroup, builder.dnsConfig);
            this.sharedDnsResolver = dnsResolverGroup.createAddressResolver(sharedEventLoopGroup);
        } else {
            this.dnsResolverGroup = null;
            this.sharedDnsResolver = null;
        }

        if (shareTimer) {
            this.sharedTimer = new HashedWheelTimer(new DefaultThreadFactory("pulsar-shared-timer"), 1, TimeUnit.MILLISECONDS);
            this.createdTimer = true;
        } else {
            this.sharedTimer = null;
            this.createdTimer = false;
        }
    }

    @Override
    public void close() {
        if (referenceCount.decrementAndGet() <= 0) {
            log.info("Closing shared resources");
            
            if (sharedTimer != null && createdTimer) {
                try {
                    sharedTimer.stop();
                } catch (Exception e) {
                    log.warn("Error closing shared timer", e);
                }
            }

            if (dnsResolverGroup != null) {
                try {
                    dnsResolverGroup.close();
                } catch (Exception e) {
                    log.warn("Error closing shared DNS resolver group", e);
                }
            }

            if (sharedEventLoopGroup != null && createdEventLoopGroup) {
                try {
                    sharedEventLoopGroup.shutdownGracefully().await(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    log.warn("Error closing shared event loop group", e);
                }
            }

            if (sharedScheduledExecutor != null) {
                try {
                    sharedScheduledExecutor.shutdown();
                } catch (Exception e) {
                    log.warn("Error closing shared scheduled executor", e);
                }
            }

            if (sharedLookupExecutor != null) {
                try {
                    sharedLookupExecutor.shutdown();
                } catch (Exception e) {
                    log.warn("Error closing shared lookup executor", e);
                }
            }

            if (sharedInternalExecutor != null) {
                try {
                    sharedInternalExecutor.shutdown();
                } catch (Exception e) {
                    log.warn("Error closing shared internal executor", e);
                }
            }

            if (sharedExternalExecutor != null) {
                try {
                    sharedExternalExecutor.shutdown();
                } catch (Exception e) {
                    log.warn("Error closing shared external executor", e);
                }
            }
        }
    }

    public void incrementReferenceCount() {
        referenceCount.incrementAndGet();
    }

    public int getReferenceCount() {
        return referenceCount.get();
    }

    /**
     * Implementation of SharedResourcesBuilder.
     */
    public static class SharedResourcesBuilderImpl implements PulsarClientSharedResources.SharedResourcesBuilder {

        boolean shareThreadPools = false;
        boolean shareDnsResolver = false;
        boolean shareEventLoop = false;
        boolean shareTimer = false;
        int numIoThreads = Runtime.getRuntime().availableProcessors();
        int numListenerThreads = Runtime.getRuntime().availableProcessors();
        boolean enableBusyWait = false;
        DnsConfigImpl dnsConfig = new DnsConfigImpl();

        @Override
        public SharedResourcesBuilder shareThreadPools(boolean shareThreadPools) {
            this.shareThreadPools = shareThreadPools;
            return this;
        }

        @Override
        public SharedResourcesBuilder shareDnsResolver(boolean shareDnsResolver) {
            this.shareDnsResolver = shareDnsResolver;
            return this;
        }

        @Override
        public SharedResourcesBuilder shareEventLoop(boolean shareEventLoop) {
            this.shareEventLoop = shareEventLoop;
            return this;
        }

        @Override
        public SharedResourcesBuilder shareTimer(boolean shareTimer) {
            this.shareTimer = shareTimer;
            return this;
        }

        @Override
        public SharedResourcesBuilder numIoThreads(int numIoThreads) {
            this.numIoThreads = numIoThreads;
            return this;
        }

        @Override
        public SharedResourcesBuilder numListenerThreads(int numListenerThreads) {
            this.numListenerThreads = numListenerThreads;
            return this;
        }

        @Override
        public SharedResourcesBuilder dnsConfig(PulsarClientSharedResources.DnsConfig dnsConfig) {
            this.dnsConfig = (DnsConfigImpl) dnsConfig;
            return this;
        }

        @Override
        public SharedResourcesBuilder enableBusyWait(boolean enableBusyWait) {
            this.enableBusyWait = enableBusyWait;
            return this;
        }

        @Override
        public PulsarClientSharedResources build() {
            return new PulsarClientSharedResourcesImpl(this);
        }
    }

    /**
     * Implementation of DnsConfig.
     */
    public static class DnsConfigImpl implements PulsarClientSharedResources.DnsConfig {

        private final List<InetSocketAddress> dnsServerAddresses;
        private final InetSocketAddress dnsLookupBindAddress;
        private final int dnsLookupBindPort;
        private final int dnsCacheTtlSeconds;
        private final int dnsNegativeCacheTtlSeconds;
        private final int dnsQueryTimeoutMs;
        private final int dnsResolveTimeoutMs;

        public DnsConfigImpl() {
            this.dnsServerAddresses = null;
            this.dnsLookupBindAddress = null;
            this.dnsLookupBindPort = 0;
            this.dnsCacheTtlSeconds = 60;
            this.dnsNegativeCacheTtlSeconds = 10;
            this.dnsQueryTimeoutMs = 5000;
            this.dnsResolveTimeoutMs = 10000;
        }

        public DnsConfigImpl(DnsConfigBuilderImpl builder) {
            this.dnsServerAddresses = builder.dnsServerAddresses;
            this.dnsLookupBindAddress = builder.dnsLookupBindAddress;
            this.dnsLookupBindPort = builder.dnsLookupBindPort;
            this.dnsCacheTtlSeconds = builder.dnsCacheTtlSeconds;
            this.dnsNegativeCacheTtlSeconds = builder.dnsNegativeCacheTtlSeconds;
            this.dnsQueryTimeoutMs = builder.dnsQueryTimeoutMs;
            this.dnsResolveTimeoutMs = builder.dnsResolveTimeoutMs;
        }

        @Override
        public List<InetSocketAddress> getDnsServerAddresses() {
            return dnsServerAddresses;
        }

        @Override
        public InetSocketAddress getDnsLookupBindAddress() {
            return dnsLookupBindAddress;
        }

        @Override
        public int getDnsLookupBindPort() {
            return dnsLookupBindPort;
        }

        @Override
        public int getDnsCacheTtlSeconds() {
            return dnsCacheTtlSeconds;
        }

        @Override
        public int getDnsNegativeCacheTtlSeconds() {
            return dnsNegativeCacheTtlSeconds;
        }

        @Override
        public int getDnsQueryTimeoutMs() {
            return dnsQueryTimeoutMs;
        }

        @Override
        public int getDnsResolveTimeoutMs() {
            return dnsResolveTimeoutMs;
        }
    }

    /**
     * Implementation of DnsConfig.Builder.
     */
    public static class DnsConfigBuilderImpl implements PulsarClientSharedResources.DnsConfig.Builder {

        private List<InetSocketAddress> dnsServerAddresses;
        private InetSocketAddress dnsLookupBindAddress;
        private int dnsLookupBindPort = 0;
        private int dnsCacheTtlSeconds = 60;
        private int dnsNegativeCacheTtlSeconds = 10;
        private int dnsQueryTimeoutMs = 5000;
        private int dnsResolveTimeoutMs = 10000;

        @Override
        public Builder dnsServerAddresses(List<InetSocketAddress> dnsServerAddresses) {
            this.dnsServerAddresses = dnsServerAddresses;
            return this;
        }

        @Override
        public Builder dnsLookupBindAddress(InetSocketAddress bindAddress) {
            this.dnsLookupBindAddress = bindAddress;
            return this;
        }

        @Override
        public Builder dnsLookupBindPort(int bindPort) {
            this.dnsLookupBindPort = bindPort;
            return this;
        }

        @Override
        public Builder dnsCacheTtlSeconds(int ttlSeconds) {
            this.dnsCacheTtlSeconds = ttlSeconds;
            return this;
        }

        @Override
        public Builder dnsNegativeCacheTtlSeconds(int negativeTtlSeconds) {
            this.dnsNegativeCacheTtlSeconds = negativeTtlSeconds;
            return this;
        }

        @Override
        public Builder dnsQueryTimeoutMs(int queryTimeoutMs) {
            this.dnsQueryTimeoutMs = queryTimeoutMs;
            return this;
        }

        @Override
        public Builder dnsResolveTimeoutMs(int resolveTimeoutMs) {
            this.dnsResolveTimeoutMs = resolveTimeoutMs;
            return this;
        }

        @Override
        public PulsarClientSharedResources.DnsConfig build() {
            return new DnsConfigImpl(this);
        }
    }
}
