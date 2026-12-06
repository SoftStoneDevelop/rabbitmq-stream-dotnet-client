// This source code is dual-licensed under the Apache License, version
// 2.0, and the Mozilla Public License, version 2.0.
// Copyright (c) 2017-2023 Broadcom. All Rights Reserved. The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.

using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Net;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace RabbitMQStreamBenchmark‎
{
    public class MyGzipCompressionCodec : ICompressionCodec
    {
        private ReadOnlySequence<byte> compressedReadOnlySequence;

        public void Compress(List<Message> messages, CompressionLevel compressionLevel)
        {
            var messagesSpan = CollectionsMarshal.AsSpan(messages);
            var unCompressedSize = 0;
            MessagesCount = messagesSpan.Length;
            foreach (var msg in messagesSpan)
            {
                unCompressedSize += 4 + msg.Size;
            }

            UnCompressedSize = unCompressedSize;

            var tempArray = ArrayPool<byte>.Shared.Rent(UnCompressedSize);
            using var compressedMemory = new MemoryStream();
            try
            {
                var offset = 0;
                var uncompressedData = tempArray.AsSpan(0, UnCompressedSize);
                foreach (var msg in messagesSpan)
                {
                    BinaryPrimitives.WriteUInt32BigEndian(uncompressedData.Slice(offset), (uint)msg.Size);
                    offset += 4;
                    offset += msg.Write(uncompressedData.Slice(offset));
                }

                using (var gZipStream = new GZipStream(compressedMemory, compressionLevel, true))
                {
                    gZipStream.Write(uncompressedData);
                }

                if (!compressedMemory.TryGetBuffer(out var compressedBuffer))
                {
                    throw new Exception("Unforeseen behavior error. It is expected that the internal buffer is available.");
                }

                compressedReadOnlySequence = new ReadOnlySequence<byte>(compressedBuffer.Array, compressedBuffer.Offset, compressedBuffer.Count);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(tempArray);
            }
        }

        public int Write(Span<byte> span)
        {
            compressedReadOnlySequence.CopyTo(span);
            return (int)compressedReadOnlySequence.Length;
        }

        public int CompressedSize => (int)compressedReadOnlySequence.Length;
        public int UnCompressedSize { get; private set; }
        public int MessagesCount { get; private set; }
        public CompressionType CompressionType => CompressionType.Gzip;

        public ReadOnlySequence<byte> UnCompress(ReadOnlySequence<byte> source, uint dataLen, uint unCompressedDataSize)
        {
            using var sourceMemoryStream = new MemoryStream(source.ToArray(), 0, (int)dataLen);
            using var resultMemoryStream = new MemoryStream((int)unCompressedDataSize);
            using (var gZipStream =
                   new GZipStream(sourceMemoryStream, CompressionMode.Decompress))
            {
                gZipStream.CopyTo(resultMemoryStream);
            }

            return new ReadOnlySequence<byte>(resultMemoryStream.ToArray());
        }
    }

    [MemoryDiagnoser]
    [SimpleJob(RuntimeMoniker.Net80)]
    public class CompressBenchmark : BenchmarkBase
    {
        [Params(100, 1_000, 10_000)]
        public int MessagesCount;

        private Producer _producer;
        private List<Message> _messages;
        private List<Message> _currentMessages;

        [GlobalSetup]
        public async Task GlobalSetup()
        {
            _messages = new List<Message>(10_000);
            for (var i = 0; i < 10_000; i++)
            {
                var data = new byte[i];
                Random.Shared.NextBytes(data);
                _messages.Add(new Message(data));
            }

            StreamCompressionCodecs.RegisterCodec<MyGzipCompressionCodec>((CompressionType)5);
            await OneTimeSetUp().ConfigureAwait(false);

            var streamSystemConfig = new StreamSystemConfig()
            {
                Endpoints = new List<EndPoint> { new IPEndPoint(IPAddress.Loopback, _container.GetMappedPublicPort(5552)) }
            };
            var system = await StreamSystem.Create(streamSystemConfig).ConfigureAwait(false);
            const string StreamName = "compression-stream";
            await system.CreateStream(new StreamSpec(StreamName)).ConfigureAwait(false);

            var producerConfig = new ProducerConfig(system, StreamName);
            _producer = await Producer.Create(producerConfig).ConfigureAwait(false);
        }

        [GlobalCleanup]
        public async Task GlobalCleanup()
        {
            await OneTimeTearDown().ConfigureAwait(false);
        }

        [IterationSetup]
        public void IterationSetup()
        {
            _currentMessages = new List<Message>(MessagesCount);
            for (var i = 0; i < MessagesCount; i++)
            {
                _currentMessages.Add(_messages[i]);
            }
        }

        [IterationCleanup]
        public void IterationCleanup()
        {
            _currentMessages = null;
        }

        [Benchmark(Baseline = true, Description = "Current")]
        public async Task CurrentAsync()
        {
            await _producer.Send(_currentMessages, CompressionType.Gzip).ConfigureAwait(false);
        }

        [Benchmark(Baseline = false, Description = "New GzipCompressionCodec Fastest")]
        public async Task FastestAsync()
        {
            await _producer.Send(_currentMessages, (CompressionType)5, CompressionLevel.Fastest).ConfigureAwait(false);
        }

        [Benchmark(Baseline = false, Description = "New GzipCompressionCodec Optimal")]
        public async Task OptimalAsync()
        {
            await _producer.Send(_currentMessages, (CompressionType)5, CompressionLevel.Optimal).ConfigureAwait(false);
        }

        [Benchmark(Baseline = false, Description = "New GzipCompressionCodec SmallestSize")]
        public async Task SmallestSizeAsync()
        {
            await _producer.Send(_currentMessages, (CompressionType)5, CompressionLevel.SmallestSize).ConfigureAwait(false);
        }
    }
}
