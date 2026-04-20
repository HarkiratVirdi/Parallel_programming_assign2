using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Tasks;

namespace PipelineWithQueues
{
    class Program
    {
        private const int TotalElements = 50_000_000;
        private const int NumberOfRuns = 10;
        private const int PipelineChunkSize = 8192;

        static void Main(string[] Args)
        {
            Console.WriteLine("Creating original random dataset...");
            double[] OriginalData = CreateRandomArray(TotalElements, 42);

            double TotalSequentialTime = 0;
            double TotalPipelineTime = 0;
            double TotalParallelForTime = 0;

            for (int CurrentRun = 1; CurrentRun <= NumberOfRuns; CurrentRun++)
            {
                Console.WriteLine($"\n=========== RUN {CurrentRun} ===========");

                double[] SequentialData = (double[])OriginalData.Clone();
                double[] PipelineData = (double[])OriginalData.Clone();
                double[] ParallelForData = (double[])OriginalData.Clone();

                double SequentialTime = MeasureExecutionTime(() => SequentialCompute(SequentialData));
                TotalSequentialTime += SequentialTime;
                Console.WriteLine($"Sequential time:   {SequentialTime:F2} ms");

                double PipelineTime = MeasureExecutionTime(() => PipelineCompute(PipelineData));
                TotalPipelineTime += PipelineTime;
                Console.WriteLine($"Pipeline time:     {PipelineTime:F2} ms");

                bool PipelineIsCorrect = ArraysAreIdentical(SequentialData, PipelineData);
                Console.WriteLine($"Pipeline correct:  {PipelineIsCorrect}");

                double ParallelForTime = MeasureExecutionTime(() => ParallelForCompute(ParallelForData));
                TotalParallelForTime += ParallelForTime;
                Console.WriteLine($"Parallel.For time: {ParallelForTime:F2} ms");

                bool ParallelForIsCorrect = ArraysAreIdentical(SequentialData, ParallelForData);
                Console.WriteLine($"Parallel.For correct: {ParallelForIsCorrect}");

                if (!PipelineIsCorrect || !ParallelForIsCorrect)
                {
                    Console.WriteLine("ERROR: Results are not identical.");
                    return;
                }
            }

            double AverageSequentialTime = TotalSequentialTime / NumberOfRuns;
            double AveragePipelineTime = TotalPipelineTime / NumberOfRuns;
            double AverageParallelForTime = TotalParallelForTime / NumberOfRuns;

            double PipelineSpeedup = AverageSequentialTime / AveragePipelineTime;
            double ParallelForSpeedup = AverageSequentialTime / AverageParallelForTime;

            Console.WriteLine("\n=========== FINAL RESULTS ===========");
            Console.WriteLine($"Average Sequential Time:   {AverageSequentialTime:F2} ms");
            Console.WriteLine($"Average Pipeline Time:     {AveragePipelineTime:F2} ms");
            Console.WriteLine($"Average Parallel.For Time: {AverageParallelForTime:F2} ms");

            Console.WriteLine("\n=========== SPEEDUPS ===========");
            Console.WriteLine($"Pipeline Speedup:     {PipelineSpeedup:F4}x");
            Console.WriteLine($"Parallel.For Speedup: {ParallelForSpeedup:F4}x");
        }

        static double[] CreateRandomArray(int Size, int Seed)
        {
            Random RandomGenerator = new Random(Seed);
            double[] DataArray = new double[Size];

            for (int Index = 0; Index < Size; Index++)
            {
                DataArray[Index] = RandomGenerator.NextDouble();
            }

            return DataArray;
        }

        static double MeasureExecutionTime(Action Computation)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            Stopwatch Stopwatch = Stopwatch.StartNew();
            Computation();
            Stopwatch.Stop();

            return Stopwatch.Elapsed.TotalMilliseconds;
        }

        static void SequentialCompute(double[] DataArray)
        {
            for (int Index = 0; Index < DataArray.Length; Index++)
            {
                double Value = DataArray[Index];
                Value = ComputeStage1(Value);
                Value = ComputeStage2(Value);
                Value = ComputeStage3(Value);
                Value = ComputeStage4(Value);
                DataArray[Index] = Value;
            }
        }

        static void PipelineCompute(double[] DataArray)
        {
            int TotalChunks = (DataArray.Length + PipelineChunkSize - 1) / PipelineChunkSize;

            var Stage1ToStage2Queue = new BlockingCollection<DataChunk>(64);
            var Stage2ToStage3Queue = new BlockingCollection<DataChunk>(64);
            var Stage3ToStage4Queue = new BlockingCollection<DataChunk>(64);

            Task Stage1Task = Task.Run(() =>
            {
                for (int ChunkIndex = 0; ChunkIndex < TotalChunks; ChunkIndex++)
                {
                    int StartIndex = ChunkIndex * PipelineChunkSize;
                    int ChunkLength = Math.Min(PipelineChunkSize, DataArray.Length - StartIndex);

                    for (int i = StartIndex; i < StartIndex + ChunkLength; i++)
                    {
                        DataArray[i] = ComputeStage1(DataArray[i]);
                    }

                    Stage1ToStage2Queue.Add(new DataChunk(StartIndex, ChunkLength));
                }

                Stage1ToStage2Queue.CompleteAdding();
            });

            Task Stage2Task = Task.Run(() =>
            {
                foreach (var Chunk in Stage1ToStage2Queue.GetConsumingEnumerable())
                {
                    for (int i = Chunk.StartIndex; i < Chunk.StartIndex + Chunk.Length; i++)
                    {
                        DataArray[i] = ComputeStage2(DataArray[i]);
                    }

                    Stage2ToStage3Queue.Add(Chunk);
                }

                Stage2ToStage3Queue.CompleteAdding();
            });

            Task Stage3Task = Task.Run(() =>
            {
                foreach (var Chunk in Stage2ToStage3Queue.GetConsumingEnumerable())
                {
                    for (int i = Chunk.StartIndex; i < Chunk.StartIndex + Chunk.Length; i++)
                    {
                        DataArray[i] = ComputeStage3(DataArray[i]);
                    }

                    Stage3ToStage4Queue.Add(Chunk);
                }

                Stage3ToStage4Queue.CompleteAdding();
            });

            Task Stage4Task = Task.Run(() =>
            {
                foreach (var Chunk in Stage3ToStage4Queue.GetConsumingEnumerable())
                {
                    for (int i = Chunk.StartIndex; i < Chunk.StartIndex + Chunk.Length; i++)
                    {
                        DataArray[i] = ComputeStage4(DataArray[i]);
                    }
                }
            });

            Task.WaitAll(Stage1Task, Stage2Task, Stage3Task, Stage4Task);
        }

        static void ParallelForCompute(double[] DataArray)
        {
            Parallel.For(0, DataArray.Length, Index =>
            {
                double Value = DataArray[Index];
                Value = ComputeStage1(Value);
                Value = ComputeStage2(Value);
                Value = ComputeStage3(Value);
                Value = ComputeStage4(Value);
                DataArray[Index] = Value;
            });
        }

        static double ComputeStage1(double InputValue)
        {
            return Math.Sqrt(Math.Sin(Math.Cos(InputValue)));
        }

        static double ComputeStage2(double InputValue)
        {
            return Math.Log(Math.Cosh(Math.Sinh(InputValue)));
        }

        static double ComputeStage3(double InputValue)
        {
            return Math.Log(Math.Sin(Math.Cos(InputValue)));
        }

        static double ComputeStage4(double InputValue)
        {
            return Math.Pow(
                Math.Pow(Math.Cos(Math.Pow(Math.Sin(InputValue), 2.0)), 2.0),
                3.2
            );
        }

        static bool ArraysAreIdentical(double[] FirstArray, double[] SecondArray)
        {
            if (FirstArray.Length != SecondArray.Length)
                return false;

            for (int Index = 0; Index < FirstArray.Length; Index++)
            {
                long BitsA = BitConverter.DoubleToInt64Bits(FirstArray[Index]);
                long BitsB = BitConverter.DoubleToInt64Bits(SecondArray[Index]);

                if (BitsA != BitsB)
                    return false;
            }

            return true;
        }

        readonly struct DataChunk
        {
            public int StartIndex { get; }
            public int Length { get; }

            public DataChunk(int StartIndex, int Length)
            {
                this.StartIndex = StartIndex;
                this.Length = Length;
            }
        }
    }
}