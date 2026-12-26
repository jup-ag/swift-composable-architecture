@preconcurrency import Combine
import Foundation

@usableFromInline
enum EffectOrder {
  @usableFromInline static let current = TaskLocal<Int?>(wrappedValue: nil)

  private static let latest = LockIsolated(0)

  static func startNext<R>(_ operation: (DependencyValues.Continuation) -> R) -> R {
    let number = self.latest.withValue {
      $0 += 1
      return $0
    }
    return self.current.withValue(number) {
      withEscapedDependencies(operation)
    }
  }

  static func startLater<R>(_ operation: () -> R) -> R {
    self.current.withValue(self.later, operation: operation)
  }

  @usableFromInline
  static var later: Int? {
    self.current.get() == self.latest.value ? self.current.get() : nil
  }
}

final class ReplaceableEffect<ID: Hashable & Sendable>: @unchecked Sendable {
  private let id: ID
  private let path: NavigationIDPath
  private let keys: [_CancelID]

  init(id: ID, path: NavigationIDPath) {
    self.id = id
    self.path = path
    self.keys = path.prefixes.map { _CancelID(id: id, navigationIDPath: $0) }
    _replaceableEffects.insert(at: self.keys)
  }

  deinit {
    _replaceableEffects.remove(at: self.keys)
  }

  func run(cancelInFlight: Bool, operation: @escaping @Sendable () async -> Void) async {
    let (cancellable, task) = _cancellationCancellables.withValue {
      let isReplaced = _replaceableEffects.isReplaced(at: self.keys)
      if cancelInFlight, !isReplaced {
        $0.replace(id: self.id, path: self.path, upTo: EffectOrder.current.get() ?? .max)
      }
      let task = Task { await operation() }
      let cancellable = AnyCancellable { task.cancel() }
      if isReplaced {
        cancellable.cancel()
      }
      $0.insert(cancellable, at: self.id, path: self.path)
      return (cancellable, task)
    }
    await task.cancellableValue
    _cancellationCancellables.withValue {
      $0.remove(cancellable, at: self.id, path: self.path)
    }
  }
}

let _replaceableEffects = ReplaceableEffectsCollection()

final class ReplaceableEffectsCollection: @unchecked Sendable {
  private typealias Entry = (effects: Int, replacedBy: Int)

  private let lock = NSLock()
  private var storage: [_CancelID: Entry] = [:]

  func insert(at keys: [_CancelID]) {
    self.lock.withLock {
      for key in keys {
        self.storage[key, default: (0, 0)].effects += 1
      }
    }
  }

  func remove(at keys: [_CancelID]) {
    self.lock.withLock {
      for key in keys {
        guard let index = self.storage.index(forKey: key) else { continue }
        self.storage.values[index].effects -= 1
        if self.storage.values[index].effects == 0 {
          self.storage.remove(at: index)
        }
      }
    }
  }

  func replace(at key: _CancelID) {
    guard let number = EffectOrder.current.get() else { return }
    self.lock.withLock {
      self.storage[key]?.replacedBy = number
    }
  }

  func isReplaced(at keys: [_CancelID]) -> Bool {
    guard let number = EffectOrder.current.get() else { return false }
    return self.lock.withLock {
      keys.contains { self.storage[$0].map { $0.replacedBy > number } ?? false }
    }
  }

  func exists(at id: some Hashable) -> Bool {
    self.lock.withLock {
      self.storage[_CancelID(id: id, navigationIDPath: NavigationIDPath())] != nil
    }
  }
}
