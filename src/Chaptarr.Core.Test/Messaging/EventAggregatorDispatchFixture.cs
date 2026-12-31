using System;
using System.Threading;
using Moq;
using NLog;
using NUnit.Framework;
using NzbDrone.Common;
using NzbDrone.Common.Messaging;
using NzbDrone.Core.Messaging.Events;

namespace Chaptarr.Core.Test.Messaging
{
    [TestFixture]
    [NonParallelizable]
    public class EventAggregatorDispatchFixture
    {
        private sealed class Outer : IEvent
        {
        }

        private sealed class Inner : IEvent
        {
        }

        [Test]
        public void should_dispatch_nested_events_when_all_slots_are_occupied()
        {
            const int slots = 32;
            var timeout = TimeSpan.FromSeconds(10);
            using var ready = new CountdownEvent(slots);
            using var publish = new ManualResetEventSlim();
            using var delivered = new CountdownEvent(slots);
            var factory = new Mock<IServiceFactory>();
            var handler = new Mock<IHandleAsync<IEvent>>();
            factory.Setup(f => f.BuildAll<IHandleAsync<IEvent>>()).Returns(new[] { handler.Object });
            var bus = new EventAggregator(LogManager.GetLogger(nameof(EventAggregatorDispatchFixture)), factory.Object);
            handler.Setup(h => h.HandleAsync(It.IsAny<IEvent>())).Callback<IEvent>(message =>
            {
                if (message is Outer)
                {
                    ready.Signal();
                    publish.Wait();
                    bus.PublishEvent(new Inner());
                }
                else if (message is Inner)
                {
                    delivered.Signal();
                }
            });

            // Ensure a slow thread pool ramp-up cannot prevent the outer handlers from meeting.
            ThreadPool.GetMinThreads(out var workers, out var io);
            try
            {
                Assert.That(ThreadPool.SetMinThreads(Math.Max(workers, slots * 2), io), Is.True);
                for (var i = 0; i < slots; i++)
                {
                    bus.PublishEvent(new Outer());
                }

                Assert.That(ready.Wait(timeout), Is.True, "Outer handlers did not occupy all slots");
                publish.Set();
                Assert.That(delivered.Wait(timeout), Is.True, "Nested dispatch stalled");
                bus.StopAsyncDispatch();
                handler.Verify(h => h.HandleAsync(It.IsAny<Inner>()), Times.Exactly(slots));
            }
            finally
            {
                publish.Set();
                ThreadPool.SetMinThreads(workers, io);
            }
        }
    }
}
