// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Buffers;
using System.Collections.Generic;
using System.Net;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace RabbitMQStreamBenchmark‎
{
    [MemoryDiagnoser]
    [SimpleJob(RuntimeMoniker.Net80)]
    public class MemoryPoolBenchmark : BenchmarkBase
    {
        [Params(10, 100, 1_000, 10_000)]
        public int MessagesCount;

        private Producer _producerWithRelease;
        private Producer _producerWithoutRelease;
        private static readonly byte[] s_messageData = new byte[10_000];

        [GlobalSetup]
        public async Task GlobalSetup()
        {
            await OneTimeSetUp().ConfigureAwait(false);

            var streamSystemConfig = new StreamSystemConfig()
            {
                Endpoints = new List<EndPoint> { new IPEndPoint(IPAddress.Loopback, _container.GetMappedPublicPort(5552)) }
            };
            var system = await StreamSystem.Create(streamSystemConfig).ConfigureAwait(false);
            const string StreamName = "array-pool-benchmark-stream";
            await system.CreateStream(new StreamSpec(StreamName)).ConfigureAwait(false);

            var producerWithReleaseConfig = new ProducerConfig(system, StreamName)
            {
                ConfirmationHandler = confirm =>
                {
                    if (confirm.Status == ConfirmationStatus.Confirmed)
                    {
                        foreach (var message in confirm.Messages)
                        {
                            message.Release();
                        }
                    }

                    return Task.CompletedTask;
                }
            };

            _producerWithRelease = await Producer.Create(producerWithReleaseConfig).ConfigureAwait(false);

            var producerConfig = new ProducerConfig(system, StreamName);
            _producerWithoutRelease = await Producer.Create(producerConfig).ConfigureAwait(false);
        }

        [GlobalCleanup]
        public async Task GlobalCleanup()
        {
            await OneTimeTearDown().ConfigureAwait(false);
        }

        [Benchmark(Baseline = true, Description = "WithoutRelease")]
        public async Task WithoutReleaseAsync()
        {
            for (var i = 0; i < MessagesCount; i++)
            {
                var data = new byte[s_messageData.Length];
                s_messageData.CopyTo(data.AsSpan());
                await _producerWithoutRelease.Send(new Message(data)).ConfigureAwait(false);
            }
        }

        [Benchmark(Baseline = false, Description = "WithoutRelease")]
        public async Task WithReleaseAsync()
        {
            for (var i = 0; i < MessagesCount; i++)
            {
                var memory = MemoryPool<byte>.Shared.Rent(s_messageData.Length);
                s_messageData.CopyTo(memory.Memory);
                await _producerWithRelease.Send(new MessageMemory(memory, s_messageData.Length)).ConfigureAwait(false);
            }
        }
    }
}
