//
//  AsyncSequence+SwitchMap.swift
//  AsyncExtensions
//
//  Created by Yehor Kyrylov on 11.07.2026.
//

public extension AsyncSequence where Self: Sendable, Element: Sendable {
  /// Maps each element to an inner async sequence and republishes the elements of the most
  /// recent one. A new base element cancels the previous inner sequence and awaits its
  /// termination before subscribing to the next one, so elements of consecutive inner
  /// sequences never interleave.
  ///
  /// ```
  /// let bindings = AsyncBufferedChannel<Audio>()
  /// let events = bindings.switchMap { audio in service.events(for: audio) }
  ///
  /// for await event in events {
  ///     // events of the most recently bound audio only
  /// }
  /// ```
  ///
  /// Unlike `flatMapLatest`/`switchToLatest`, the inner iterator never crosses a task
  /// boundary — only the inner *sequence* has to be `Sendable` — which makes the operator
  /// usable with `AnyAsyncSequence`, whose iterator is not `Sendable`.
  ///
  /// - parameter transform: A transform returning the inner async sequence to switch to.
  /// - Returns: An async sequence emitting the elements of the latest inner async sequence.
  func switchMap<InnerSequence: AsyncSequence & Sendable>(
    _ transform: @Sendable @escaping (Element) async -> InnerSequence
  ) -> AsyncSwitchMapSequence<Self, InnerSequence> {
    AsyncSwitchMapSequence(base: self, transform: transform)
  }
}

public struct AsyncSwitchMapSequence<Base: AsyncSequence & Sendable, InnerSequence: AsyncSequence & Sendable>: AsyncSequence, Sendable
where Base.Element: Sendable, InnerSequence.Element: Sendable {
  public typealias Element = InnerSequence.Element

  let base: Base
  let transform: @Sendable (Base.Element) async -> InnerSequence

  public func makeAsyncIterator() -> Iterator {
    Iterator(base: base, transform: transform)
  }

  public struct Iterator: AsyncIteratorProtocol {
    var streamIterator: AsyncStream<Element>.Iterator
    let driverTask: Task<Void, Never>

    init(
      base: Base,
      transform: @Sendable @escaping (Base.Element) async -> InnerSequence
    ) {
      let (stream, continuation) = AsyncStream<Element>.makeStream()

      let driverTask = Task {
        var innerTask: Task<Void, Never>?
        var baseIterator = base.makeAsyncIterator()

        while let element = try? await baseIterator.next() {
          innerTask?.cancel()
          await innerTask?.value

          guard !Task.isCancelled else {
            break
          }

          let innerSequence = await transform(element)

          innerTask = Task {
            var innerIterator = innerSequence.makeAsyncIterator()

            while !Task.isCancelled, let innerElement = try? await innerIterator.next() {
              continuation.yield(innerElement)
            }
          }
        }

        // A cancelled driver takes the last inner sequence down with it; a finished base
        // lets the last inner sequence run to completion (switch-to-latest semantics).
        if Task.isCancelled {
          innerTask?.cancel()
        }

        await innerTask?.value
        continuation.finish()
      }

      continuation.onTermination = { _ in
        driverTask.cancel()
      }

      self.driverTask = driverTask
      self.streamIterator = stream.makeAsyncIterator()
    }

    public mutating func next() async -> Element? {
      await streamIterator.next()
    }
  }
}
