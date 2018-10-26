Writing operators for `IAsyncEnumerable` is both easier and harder than working with `IObservable`s or Reactive Streams `Publisher`s. It is easier for intermediate operators such as `Map` and `Filter` where `async`/`await` and compiler generated state machines line up pretty well. It is harder for operators working with multiple sources or time  because one can only `await` one thing in an async method at a time and often there is no clear thing to await first or that how many awaitable primitives to introduce.

In this wiki, I'll explain how to write such easy and complicated operators.

# `IAsyncEnumerable` primer

Despite the popularity of Rx.NET for push-based declarative data processing and the success of the non-blocking backpressure-enabled RxJava, there is always the buzz that maybe it is possible to have convenient backpressure via coroutines, continuations, async-await or fibers.

One option is to make `IEnumerable`/`IEnumerator` support async/await and let the compiler work out the resumption state machine. We only have to await the next item and the concurrency is taken care of.

There were several proposals about such an async enumerable, and the latest one that [seems to be winning](https://github.com/dotnet/corefx/issues/32640) is defined as follows.