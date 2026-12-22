(ns xitdb.linked
  "Public helpers for on-disk linked lists (`XITDBWriteLinkedArrayList`, what a
  Clojure list is stored as) that go beyond `clojure.core`: inserting anywhere,
  keeping a range and joining two lists, each in O(log n).

      (swap! db update :queue xlinked/insert 2 \"new\")
      (swap! db update :queue xlinked/slice 0 100)
      (swap! db update :queue xlinked/join (:backlog @db))

  They work inside a transaction. Like `assoc` there, they change the list in
  place and return it."
  (:require
    [xitdb.common :as common]
    [xitdb.util.conversion :as conversion]
    [xitdb.util.operations :as operations]
    [xitdb.util.validation :as validation])
  (:import
    [io.github.radarroark.xitdb ReadLinkedArrayList WriteLinkedArrayList]))

(defn- writable-list
  "The engine list behind `coll`, which must come from the current transaction."
  ^WriteLinkedArrayList [coll operation-name]
  (let [wlal (common/unwrap coll)]
    (when-not (instance? WriteLinkedArrayList wlal)
      (throw (IllegalArgumentException.
               (str operation-name " requires a linked list read inside swap!, got: "
                    (type coll)))))
    wlal))

(defn insert
  "Inserts `v` into linked list `coll` so that it ends up at index `i`, moving the
  elements from there on up by one. An `i` equal to the count appends.
  Throws IllegalArgumentException when `i` is out of bounds."
  [coll i v]
  (let [wlal (writable-list coll "insert")]
    (validation/validate-index-bounds i (.count wlal) "Linked list insert")
    (if (= i (.count wlal))
      (operations/linked-array-list-append-value! wlal (common/unwrap v))
      (operations/linked-array-list-insert-value! wlal i (common/unwrap v)))
    coll))

(defn slice
  "Keeps only the elements of linked list `coll` from index `start` (inclusive) to
  `end` (exclusive), which defaults to the count, like `subvec`.
  Throws IllegalArgumentException when the range is out of bounds."
  ([coll start]
   (slice coll start (.count (writable-list coll "slice"))))
  ([coll start end]
   (let [wlal (writable-list coll "slice")]
     (validation/validate-index-bounds end (.count wlal) "Linked list slice end")
     (validation/validate-index-bounds start end "Linked list slice start")
     (.slice wlal start (- end start))
     coll)))

(defn join
  "Appends every element of `other` to linked list `coll`.
  When `other` is a linked list of the same database, the two share their storage
  and nothing is copied, however long they are. `other` can also be any other
  sequential collection, whose elements are appended one by one, or nil.

  Sharing storage freezes the data written so far in the transaction, as
  `xitdb.db/freeze!` does, so `other` keeps its own contents when `coll` changes
  afterwards. That holds for values read again after the join: a nested value
  obtained before it is still the shared one, and changing it changes both lists."
  [coll other]
  (let [wlal (writable-list coll "join")
        list (common/unwrap other)]
    (cond
      (instance? ReadLinkedArrayList list)
      (.concat wlal (conversion/slot-of! (.-cursor wlal) list))

      (or (nil? other) (sequential? other) (instance? java.util.List other))
      (do
        (validation/validate-not-lazy-seq other)
        (doseq [v other]
          (operations/linked-array-list-append-value! wlal (common/unwrap v))))

      :else
      (throw (IllegalArgumentException.
               (str "join requires a sequential collection, got: " (type other)))))
    coll))
