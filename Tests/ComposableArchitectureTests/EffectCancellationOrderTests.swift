@preconcurrency import Combine
@_spi(Internals) import ComposableArchitecture
import XCTest

final class EffectCancellationOrderTests: BaseTCATestCase {
  fileprivate typealias Row = (label: String, sent: [Sent], responses: [Int])

  private let mainQueue = DispatchQueue.test

  override func invokeTest() {
    withMainSerialExecutor {
      super.invokeTest()
    }
  }

  @MainActor
  func testEffectThatStartsLateIsStillReplacedByTheOneSentAfterIt() async {
    let rows: [Row] = [
      (
        "the later one is in flight",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent { self.request(2).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [2]
      ),
      (
        "the later one has finished",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent { self.request(2, takes: 0).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [2]
      ),
      (
        "the earlier one cancels nothing in flight itself",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID())) },
          Sent { self.request(2).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [2]
      ),
      (
        "the earlier one is merged with a publisher",
        [
          Sent {
            .merge(
              self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)),
              .publisher { Empty() }
            )
          },
          Sent { self.request(2).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [2]
      ),
      (
        "the later one is a publisher",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent { self.publisher(2).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [2]
      ),
      (
        "the later one uses withTaskCancellation",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent {
            .run { send in
              await withTaskCancellation(id: RequestID(), cancelInFlight: true) {
                await send(2)
              }
            }
          },
        ],
        [2]
      ),
      (
        "the later one comes after an operation",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent {
            .concatenate(
              .run { _ in },
              self.request(2).cancellable(id: RequestID(), cancelInFlight: true)
            )
          },
        ],
        [2]
      ),
      (
        "the later one comes after a cancellation",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent {
            .concatenate(
              .cancel(id: RequestID()),
              self.request(2).cancellable(id: RequestID(), cancelInFlight: true)
            )
          },
        ],
        [2]
      ),
      (
        "three in a row start in the order 3, 1, 2",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent {
            self.late(
              self.request(2).cancellable(id: RequestID(), cancelInFlight: true), by: 16)
          },
          Sent { self.request(3).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [3]
      ),
      (
        "the later one is the parent's",
        [
          Sent(from: .child) {
            self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true))
          },
          Sent { self.request(2).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [2]
      ),
      (
        "one of the parent's starts between two of the child's",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent(from: .child) {
            self.late(
              self.request(2).cancellable(id: RequestID(), cancelInFlight: true), by: 16)
          },
          Sent(from: .child) {
            self.request(3).cancellable(id: RequestID(), cancelInFlight: true)
          },
        ],
        [1, 3]
      ),
    ]

    await self.assertResponses(rows)
  }

  @MainActor
  func testEffectThatStartsLateDoesNotStopTheOneSentAfterIt() async {
    let rows: [Row] = [
      (
        "the later one cancels nothing in flight itself",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent { self.request(2).cancellable(id: RequestID()) },
        ],
        [1, 2]
      ),
      (
        "the later one cancels nothing in flight itself and is cancelled halfway",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent {
            .merge(self.request(2), self.request(3, takes: 5)).cancellable(id: RequestID())
          },
          Sent(at: 2) { .cancel(id: RequestID()) },
        ],
        [1, 2]
      ),
      (
        "the later one is the child's",
        [
          Sent { self.late(self.request(1).cancellable(id: RequestID(), cancelInFlight: true)) },
          Sent(from: .child) {
            self.request(2).cancellable(id: RequestID(), cancelInFlight: true)
          },
        ],
        [1, 2]
      ),
      (
        "the later one has been replaced after an operation",
        [
          Sent {
            .concatenate(
              self.late(.run { _ in }),
              self.request(1).cancellable(id: RequestID(), cancelInFlight: true)
            )
          },
          Sent {
            self.late(
              self.request(2).cancellable(id: RequestID(), cancelInFlight: true), by: 32)
          },
          Sent { self.request(3).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [1]
      ),
    ]

    await self.assertResponses(rows)
  }

  @MainActor
  func testEffectThatStartsLastReplacesTheOneInFlight() async {
    let stored = self.request(1, takes: 0).cancellable(id: RequestID(), cancelInFlight: true)
    let rows: [Row] = [
      (
        "after an operation",
        [
          Sent {
            .concatenate(
              self.pause(for: 1),
              self.request(1).cancellable(id: RequestID(), cancelInFlight: true)
            )
          },
          Sent { self.request(2, takes: 5).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [1]
      ),
      (
        "after an operation, with a priority",
        [
          Sent {
            .concatenate(
              self.pause(for: 1),
              self.request(1, priority: .high).cancellable(id: RequestID(), cancelInFlight: true)
            )
          },
          Sent { self.request(2, takes: 5).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [1]
      ),
      (
        "after an operation that is merged with a publisher",
        [
          Sent {
            .concatenate(
              .merge(self.pause(for: 1), .publisher { Empty() }),
              self.request(1).cancellable(id: RequestID(), cancelInFlight: true)
            )
          },
          Sent { self.request(2, takes: 5).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [1]
      ),
      (
        "after one that came after an operation",
        [
          Sent {
            .concatenate(
              .run { _ in },
              self.request(1).cancellable(id: RequestID(), cancelInFlight: true)
            )
          },
          Sent { self.late(self.request(2).cancellable(id: RequestID(), cancelInFlight: true)) },
        ],
        [2]
      ),
      (
        "after a publisher of the same action",
        [
          Sent {
            .merge(
              self.request(1).cancellable(id: RequestID(), cancelInFlight: true),
              self.publisher(2).cancellable(id: RequestID(), cancelInFlight: true)
            )
          }
        ],
        [1]
      ),
      (
        "after one that uses withTaskCancellation",
        [
          Sent {
            .run { [mainQueue = self.mainQueue] send in
              try await withTaskCancellation(id: RequestID(), cancelInFlight: true) {
                try await mainQueue.sleep(for: .seconds(1))
                await send(1)
              }
            }
          },
          Sent { self.request(2).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [2]
      ),
      (
        "late in another effect",
        [
          Sent {
            .run { [mainQueue = self.mainQueue, request = self.request(1)] send in
              try await mainQueue.sleep(for: .seconds(1))
              for await id in request.cancellable(id: RequestID(), cancelInFlight: true).actions {
                await send(id)
              }
            }
          },
          Sent { self.request(2, takes: 5).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [1]
      ),
      (
        "late in an effect that uses withTaskCancellation",
        [
          Sent {
            .run { [mainQueue = self.mainQueue] send in
              try await mainQueue.sleep(for: .seconds(1))
              await withTaskCancellation(id: RequestID(), cancelInFlight: true) {
                await send(1)
              }
            }
          },
          Sent { self.request(2, takes: 5).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [1]
      ),
      (
        "after a publisher",
        [
          Sent {
            .concatenate(
              .publisher { Empty().delay(for: 1, scheduler: self.mainQueue) },
              self.request(1).cancellable(id: RequestID(), cancelInFlight: true)
            )
          },
          Sent { self.request(2, takes: 5).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [1]
      ),
      (
        "after a pause in typing",
        [
          Sent {
            self.request(1).cancellable(id: RequestID(), cancelInFlight: true)
              .debounce(id: TypingID(), for: 1, scheduler: self.mainQueue)
          },
          Sent { self.request(2, takes: 5).cancellable(id: RequestID(), cancelInFlight: true) },
        ],
        [1]
      ),
      (
        "created once and sent again",
        [
          Sent { stored },
          Sent(at: 1) {
            self.request(2, takes: 5).cancellable(id: RequestID(), cancelInFlight: true)
          },
          Sent(at: 2) { stored },
        ],
        [1, 1]
      ),
    ]

    await self.assertResponses(rows)
  }

  @MainActor
  func testEffectsWrappedUnderTheirOwnIdentifierKeepRunning() async {
    await self.assertResponses([
      (
        "two requests that replace the earlier ones together",
        [
          Sent { self.request(1).cancellable(id: RequestID()) },
          Sent {
            .merge(
              self.request(2).cancellable(id: RequestID()),
              self.request(3).cancellable(id: RequestID())
            )
            .cancellable(id: RequestID(), cancelInFlight: true)
          },
        ],
        [2, 3]
      )
    ])
  }

  @MainActor
  private func assertResponses(_ rows: [Row]) async {
    for row in rows {
      let child = row.sent.contains { $0.sender == .child } ? Requests.State() : nil
      let store = Store(initialState: Parent.State(child: child)) {
        Parent(effects: row.sent.map(\.effect))
      }
      for second in 0...10 {
        for (index, sent) in row.sent.enumerated() where sent.second == second {
          store.send(
            sent.sender == .parent ? .requests(.send(index)) : .child(.presented(.send(index)))
          )
        }
        await Task.megaYield()
        await self.mainQueue.advance(by: 1)
      }
      XCTAssertEqual(store.withState { $0.responses.sorted() }, row.responses, row.label)
    }
  }

  private func request(
    _ id: Int,
    takes seconds: Int = 1,
    priority: TaskPriority? = nil
  ) -> Effect<Int> {
    .run(priority: priority) { [mainQueue] send in
      if seconds > 0 {
        try await mainQueue.sleep(for: .seconds(seconds))
      }
      await send(id)
    }
  }

  private func publisher(_ id: Int) -> Effect<Int> {
    .publisher { [mainQueue] in
      Just(id).delay(for: 1, scheduler: mainQueue)
    }
  }

  private func pause(for seconds: Int) -> Effect<Int> {
    .run { [mainQueue] _ in try await mainQueue.sleep(for: .seconds(seconds)) }
  }

  private func late(_ effect: Effect<Int>, by merges: Int = 8) -> Effect<Int> {
    (0..<merges).reduce(effect) { effect, _ in .merge(effect, .run { _ in }) }
  }
}

private struct RequestID: Hashable {}
private struct TypingID: Hashable {}

private struct Sent {
  enum Sender { case parent, child }

  let second: Int
  let sender: Sender
  let effect: () -> Effect<Int>

  init(
    at second: Int = 0,
    from sender: Sender = .parent,
    effect: @escaping () -> Effect<Int>
  ) {
    self.second = second
    self.sender = sender
    self.effect = effect
  }
}

@Reducer
private struct Requests {
  struct State: Equatable {}
  enum Action {
    case send(Int)
    case response(Int)
  }

  let effects: [() -> Effect<Int>]

  var body: some ReducerOf<Self> {
    Reduce { _, action in
      guard case let .send(index) = action else { return .none }
      return self.effects[index]().map(Action.response)
    }
  }
}

@Reducer
private struct Parent {
  struct State: Equatable {
    @PresentationState var child: Requests.State?
    var requests = Requests.State()
    var responses: [Int] = []
  }
  enum Action {
    case child(PresentationAction<Requests.Action>)
    case requests(Requests.Action)
  }

  let effects: [() -> Effect<Int>]

  var body: some ReducerOf<Self> {
    Scope(state: \.requests, action: \.requests) {
      Requests(effects: self.effects)
    }
    Reduce { state, action in
      switch action {
      case let .child(.presented(.response(id))), let .requests(.response(id)):
        state.responses.append(id)
      default:
        break
      }
      return .none
    }
    .ifLet(\.$child, action: \.child) {
      Requests(effects: self.effects)
    }
  }
}
