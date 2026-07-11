//
//  AsyncSequence+SwitchMapTests.swift
//
//
//  Created by Yehor Kyrylov on 11/07/2026.
//

@testable import AsyncExtensions
import XCTest

final class AsyncSequence_SwitchMapTests: XCTestCase {
  func test_switchMap_republishes_elements_of_the_inner_sequence() async {
    let base = AsyncBufferedChannel<Int>()
    let inner = AsyncBufferedChannel<String>()

    let sut = base.switchMap { _ in
      inner.eraseToAnyAsyncSequence()
    }

    var iterator = sut.makeAsyncIterator()

    base.send(1)
    inner.send("a")

    let first = await iterator.next()
    XCTAssertEqual(first, "a")

    inner.send("b")

    let second = await iterator.next()
    XCTAssertEqual(second, "b")
  }

  func test_switchMap_switches_to_the_latest_inner_sequence_and_unsubscribes_the_previous_one() async {
    let base = AsyncBufferedChannel<Int>()
    let firstInner = AsyncBufferedChannel<String>()
    let secondInner = AsyncBufferedChannel<String>()

    let sut = base.switchMap { element in
      element == 1
        ? firstInner.eraseToAnyAsyncSequence()
        : secondInner.eraseToAnyAsyncSequence()
    }

    var iterator = sut.makeAsyncIterator()

    base.send(1)
    firstInner.send("first")

    let first = await iterator.next()
    XCTAssertEqual(first, "first")

    base.send(2)
    secondInner.send("second")

    // "second" arriving proves the driver switched — the first inner is unsubscribed.
    let second = await iterator.next()
    XCTAssertEqual(second, "second")

    firstInner.send("stale")
    secondInner.send("fresh")

    let third = await iterator.next()
    XCTAssertEqual(third, "fresh")
  }

  func test_switchMap_lets_the_last_inner_sequence_finish_when_the_base_finishes() async {
    let base = AsyncBufferedChannel<Int>()
    let inner = AsyncBufferedChannel<String>()

    let sut = base.switchMap { _ in
      inner.eraseToAnyAsyncSequence()
    }

    var iterator = sut.makeAsyncIterator()

    base.send(1)
    inner.send("a")

    let first = await iterator.next()
    XCTAssertEqual(first, "a")

    base.finish()
    inner.send("b")

    let second = await iterator.next()
    XCTAssertEqual(second, "b")

    inner.finish()

    let end = await iterator.next()
    XCTAssertNil(end)
  }

  func test_switchMap_finishes_when_the_consuming_task_is_cancelled() {
    let hasCancelledExpectation = expectation(description: "The iteration has finished on cancellation")
    let hasReceivedFirstElementExpectation = expectation(description: "The first element was received")

    let base = AsyncBufferedChannel<Int>()
    let inner = AsyncBufferedChannel<String>()

    let sut = base.switchMap { _ in
      inner.eraseToAnyAsyncSequence()
    }

    let task = Task {
      for await element in sut {
        if element == "a" {
          hasReceivedFirstElementExpectation.fulfill()
        }
      }

      hasCancelledExpectation.fulfill()
    }

    base.send(1)
    inner.send("a")

    wait(for: [hasReceivedFirstElementExpectation], timeout: 1)

    task.cancel()

    wait(for: [hasCancelledExpectation], timeout: 1)
  }
}
