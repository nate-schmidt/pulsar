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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.List;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.junit.Test;

public class PulsarClientSharedResourcesTest {

    @Test
    public void testSharedResourcesBuilder() throws Exception {
        // Test basic shared resources configuration
        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder()
                .shareThreadPools(true)
                .shareDnsResolver(true)
                .shareEventLoop(true)
                .shareTimer(true)
                .numIoThreads(4)
                .numListenerThreads(2)
                .enableBusyWait(false)
                .build();

        assertTrue(sharedResources.isShareThreadPools());
        assertTrue(sharedResources.isShareDnsResolver());
        assertTrue(sharedResources.isShareEventLoop());
        assertTrue(sharedResources.isShareTimer());

        assertNotNull(sharedResources.getSharedExternalExecutor());
        assertNotNull(sharedResources.getSharedInternalExecutor());
        assertNotNull(sharedResources.getSharedLookupExecutor());
        assertNotNull(sharedResources.getSharedScheduledExecutor());
        assertNotNull(sharedResources.getSharedDnsResolver());
        assertNotNull(sharedResources.getSharedEventLoopGroup());
        assertNotNull(sharedResources.getSharedTimer());

        sharedResources.close();
    }

    @Test
    public void testSharedResourcesWithDnsConfig() throws Exception {
        List<InetSocketAddress> dnsServers = Arrays.asList(
                new InetSocketAddress("8.8.8.8", 53),
                new InetSocketAddress("8.8.4.4", 53)
        );

        PulsarClientSharedResources.DnsConfig dnsConfig = PulsarClientSharedResources.DnsConfig.builder()
                .dnsServerAddresses(dnsServers)
                .dnsCacheTtlSeconds(120)
                .dnsNegativeCacheTtlSeconds(30)
                .dnsQueryTimeoutMs(3000)
                .dnsResolveTimeoutMs(5000)
                .build();

        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder()
                .shareDnsResolver(true)
                .dnsConfig(dnsConfig)
                .build();

        assertTrue(sharedResources.isShareDnsResolver());
        assertNotNull(sharedResources.getSharedDnsResolver());

        assertEquals(dnsServers, dnsConfig.getDnsServerAddresses());
        assertEquals(120, dnsConfig.getDnsCacheTtlSeconds());
        assertEquals(30, dnsConfig.getDnsNegativeCacheTtlSeconds());
        assertEquals(3000, dnsConfig.getDnsQueryTimeoutMs());
        assertEquals(5000, dnsConfig.getDnsResolveTimeoutMs());

        sharedResources.close();
    }

    @Test
    public void testSharedResourcesPartialSharing() throws Exception {
        // Test selective sharing
        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder()
                .shareThreadPools(true)
                .shareDnsResolver(false)
                .shareEventLoop(false)
                .shareTimer(true)
                .build();

        assertTrue(sharedResources.isShareThreadPools());
        assertFalse(sharedResources.isShareDnsResolver());
        assertFalse(sharedResources.isShareEventLoop());
        assertTrue(sharedResources.isShareTimer());

        assertNotNull(sharedResources.getSharedExternalExecutor());
        assertNotNull(sharedResources.getSharedInternalExecutor());
        assertNotNull(sharedResources.getSharedLookupExecutor());
        assertNotNull(sharedResources.getSharedScheduledExecutor());
        assertNull(sharedResources.getSharedDnsResolver());
        assertNull(sharedResources.getSharedEventLoopGroup());
        assertNotNull(sharedResources.getSharedTimer());

        sharedResources.close();
    }

    @Test
    public void testPulsarClientWithSharedResources() throws Exception {
        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder()
                .shareThreadPools(true)
                .shareDnsResolver(true)
                .shareEventLoop(true)
                .shareTimer(true)
                .build();

        try {
            // This test would require a running Pulsar instance
            // For now, just verify the builder accepts shared resources
            PulsarClient.builder()
                    .serviceUrl("pulsar://localhost:6650")
                    .sharedResources(sharedResources)
                    .build();
        } catch (PulsarClientException e) {
            // Expected to fail without running Pulsar instance
            assertTrue(e.getMessage().contains("Connection refused") || 
                      e.getMessage().contains("Unable to connect"));
        } finally {
            sharedResources.close();
        }
    }

    @Test
    public void testReferenceCounting() throws Exception {
        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder()
                .shareThreadPools(true)
                .shareDnsResolver(true)
                .shareEventLoop(true)
                .shareTimer(true)
                .build();

        PulsarClientSharedResourcesImpl impl = (PulsarClientSharedResourcesImpl) sharedResources;
        
        // Initial reference count should be 0
        assertEquals(0, impl.getReferenceCount());
        
        // Simulate client usage
        impl.incrementReferenceCount();
        assertEquals(1, impl.getReferenceCount());
        
        impl.incrementReferenceCount();
        assertEquals(2, impl.getReferenceCount());
        
        // Close should decrement but not close resources yet
        sharedResources.close();
        assertEquals(1, impl.getReferenceCount());
        
        // Final close should actually close resources
        sharedResources.close();
        assertEquals(0, impl.getReferenceCount());
    }
}
