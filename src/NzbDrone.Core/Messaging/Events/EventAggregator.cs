using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NLog;
using NzbDrone.Common;
using NzbDrone.Common.EnsureThat;
using NzbDrone.Common.Messaging;
using NzbDrone.Common.TPL;
using NzbDrone.Core.Datastore;

namespace NzbDrone.Core.Messaging.Events
{
    public class EventAggregator : IEventAggregator
    {
        private const int MaxConcurrentAsyncHandlers = 32;

        // Only a callback currently holding a slot may defer work to that slot.
        // Do not flow this state to child tasks via the execution context.
        [ThreadStatic]
        private static DispatchScope _currentDispatch;

        private sealed class DispatchScope
        {
            public EventAggregator Owner;
            public Queue<Task> Pending;
        }

        private readonly Logger _logger;
        private readonly IServiceFactory _serviceFactory;
        private readonly TaskFactory _taskFactory;
        private readonly SemaphoreSlim _asyncDispatchSlots = new SemaphoreSlim(MaxConcurrentAsyncHandlers, MaxConcurrentAsyncHandlers);
        private int _asyncDispatchStopped;

        private readonly Dictionary<string, object> _eventSubscribers;

        private class EventSubscribers<TEvent>
            where TEvent : class, IEvent
        {
            public IHandle<TEvent>[] _syncHandlers;
            public IHandleAsync<TEvent>[] _asyncHandlers;
            public IHandleAsync<IEvent>[] _globalHandlers;

            public EventSubscribers(IServiceFactory serviceFactory)
            {
                _syncHandlers = serviceFactory.BuildAll<IHandle<TEvent>>()
                                              .OrderBy(GetEventHandleOrder)
                                              .ToArray();

                _globalHandlers = serviceFactory.BuildAll<IHandleAsync<IEvent>>()
                                              .ToArray();

                _asyncHandlers = serviceFactory.BuildAll<IHandleAsync<TEvent>>()
                                               .ToArray();
            }
        }

        public EventAggregator(Logger logger, IServiceFactory serviceFactory)
        {
            _logger = logger;
            _serviceFactory = serviceFactory;
            _taskFactory = new TaskFactory();
            _eventSubscribers = new Dictionary<string, object>();
        }

        public void PublishEvent<TEvent>(TEvent @event)
            where TEvent : class, IEvent
        {
            Ensure.That(@event, () => @event).IsNotNull();
            if (DatabaseAtomicOperation.DeferEvent(() => PublishEvent(@event)))
            {
                return;
            }


            var eventName = GetEventName(@event.GetType());

            /*
                        int workerThreads;
                        int completionPortThreads;
                        ThreadPool.GetAvailableThreads(out workerThreads, out completionPortThreads);

                        int maxCompletionPortThreads;
                        int maxWorkerThreads;
                        ThreadPool.GetMaxThreads(out maxWorkerThreads, out maxCompletionPortThreads);
                        int minCompletionPortThreads;
                        int minWorkerThreads;
                        ThreadPool.GetMinThreads(out minWorkerThreads, out minCompletionPortThreads);

                        _logger.Warn("Thread pool state WT:{0} PT:{1}  MAXWT:{2} MAXPT:{3} MINWT:{4} MINPT:{5}", workerThreads, completionPortThreads, maxWorkerThreads, maxCompletionPortThreads, minWorkerThreads, minCompletionPortThreads);
            */

            _logger.Trace("Publishing {0}", eventName);

            EventSubscribers<TEvent> subscribers;
            lock (_eventSubscribers)
            {
                if (!_eventSubscribers.TryGetValue(eventName, out var target))
                {
                    _eventSubscribers[eventName] = target = new EventSubscribers<TEvent>(_serviceFactory);
                }

                subscribers = target as EventSubscribers<TEvent>;
            }

            //call synchronous handlers first.
            var handlers = subscribers._syncHandlers;

            foreach (var handler in handlers)
            {
                try
                {
                    _logger.Trace("{0} -> {1}", eventName, handler.GetType().Name);
                    handler.Handle(@event);
                    _logger.Trace("{0} <- {1}", eventName, handler.GetType().Name);
                }
                catch (Exception e)
                {
                    _logger.Error(e, "{0} failed while processing [{1}]", handler.GetType().Name, eventName);
                }
            }

            foreach (var handler in subscribers._globalHandlers)
            {
                var handlerLocal = handler;
                ScheduleAsyncHandler(() => handlerLocal.HandleAsync(@event));
            }

            foreach (var handler in subscribers._asyncHandlers)
            {
                var handlerLocal = handler;
                ScheduleAsyncHandler(() =>
                {
                    _logger.Trace("{0} ~> {1}", eventName, handlerLocal.GetType().Name);
                    handlerLocal.HandleAsync(@event);
                    _logger.Trace("{0} <~ {1}", eventName, handlerLocal.GetType().Name);
                });
            }
        }

        private void ScheduleAsyncHandler(Action callback)
        {
            if (Volatile.Read(ref _asyncDispatchStopped) != 0)
            {
                return;
            }

            // TaskFactory otherwise permits an unbounded number of queued tasks. Each task can
            // retain an event graph and its handler dependencies until a thread-pool worker runs.
            // Acquire before scheduling so event publishers provide backpressure during bursts.
            if (_currentDispatch?.Owner != this)
            {
                _asyncDispatchSlots.Wait();
            }
            else if (!_asyncDispatchSlots.Wait(0))
            {
                // All slots could be publishing nested events. Let this worker drain its
                // own follow-up work after the callback returns, without recursive calls.
                var pending = _currentDispatch.Pending ??= new Queue<Task>();
                pending.Enqueue(new Task(callback, TaskCreationOptions.DenyChildAttach).LogExceptions());
                return;
            }

            if (Volatile.Read(ref _asyncDispatchStopped) != 0)
            {
                _asyncDispatchSlots.Release();
                return;
            }

            try
            {
                _taskFactory.StartNew(() =>
                {
                    var previous = _currentDispatch;
                    _currentDispatch = new DispatchScope { Owner = this };
                    try
                    {
                        callback();
                    }
                    finally
                    {
                        try
                        {
                            // Run even if the publisher threw. Each task captures its own
                            // execution context and faults independently of its siblings.
                            while (_currentDispatch.Pending?.TryDequeue(out var next) == true)
                            {
                                next.RunSynchronously(TaskScheduler.Default);
                            }
                        }
                        finally
                        {
                            _currentDispatch = previous;
                            _asyncDispatchSlots.Release();
                        }
                    }
                }, TaskCreationOptions.PreferFairness).LogExceptions();
            }
            catch
            {
                _asyncDispatchSlots.Release();
                throw;
            }
        }

        public void StopAsyncDispatch()
        {
            if (Interlocked.Exchange(ref _asyncDispatchStopped, 1) != 0)
            {
                return;
            }

            // StopApplication runs before the host disposes singleton services. Drain work that
            // already started so handlers do not keep running against a disposed container.
            var acquired = 0;
            var deadline = DateTime.UtcNow.AddSeconds(8);
            try
            {
                while (acquired < MaxConcurrentAsyncHandlers)
                {
                    var remaining = deadline - DateTime.UtcNow;
                    if (remaining <= TimeSpan.Zero || !_asyncDispatchSlots.Wait(remaining))
                    {
                        _logger.Warn("Async event handlers did not drain before the shutdown timeout");
                        break;
                    }

                    acquired++;
                }
            }
            finally
            {
                if (acquired > 0)
                {
                    _asyncDispatchSlots.Release(acquired);
                }
            }
        }

        private static string GetEventName(Type eventType)
        {
            if (!eventType.IsGenericType)
            {
                return eventType.Name;
            }

            return string.Format("{0}<{1}>", eventType.Name.Remove(eventType.Name.IndexOf('`')), eventType.GetGenericArguments()[0].Name);
        }

        internal static int GetEventHandleOrder<TEvent>(IHandle<TEvent> eventHandler)
            where TEvent : class, IEvent
        {
            var method = eventHandler.GetType().GetMethod(nameof(eventHandler.Handle), new Type[] { typeof(TEvent) });

            if (method == null)
            {
                return (int)EventHandleOrder.Any;
            }

            var attribute = method.GetCustomAttributes(typeof(EventHandleOrderAttribute), true).FirstOrDefault() as EventHandleOrderAttribute;

            if (attribute == null)
            {
                return (int)EventHandleOrder.Any;
            }

            return (int)attribute.EventHandleOrder;
        }
    }
}
