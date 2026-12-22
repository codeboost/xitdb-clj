(ns xitdb.util.conversion
  (:require
    [xitdb.common :as common]
    [xitdb.util.db-context :as db-context]
    [xitdb.util.key-hash :as key-hash]
    [xitdb.util.raw-bytes :as raw-bytes]
    [xitdb.util.sorted-key :as sorted-key]
    [xitdb.util.validation :as validation])
  (:import
    [clojure.lang PersistentTreeMap PersistentTreeSet]
    [java.nio.charset StandardCharsets]
    [java.security MessageDigest]
    [io.github.radarroark.xitdb
     Database Database$Bytes Database$Float Database$HashFunction Database$Int Database$Uint Hasher
     ReadArrayList ReadCursor ReadHashMap ReadHashSet ReadLinkedArrayList ReadSortedMap ReadSortedSet
     Slot Slotted Tag WriteArrayList WriteCountedHashMap WriteCountedHashSet WriteCursor
     WriteHashMap WriteHashSet WriteLinkedArrayList WriteSortedMap WriteSortedSet]
    [xitdb.util.raw_bytes TaggedBytes]))

(defn xit-tag->keyword
  "Converts a XitDB Tag enum to a corresponding Clojure keyword."
  [tag]
  (cond
    (= tag Tag/NONE) :none
    (= tag Tag/INDEX) :index
    (= tag Tag/ARRAY_LIST) :array-list
    (= tag Tag/LINKED_ARRAY_LIST) :linked-array-list
    (= tag Tag/HASH_MAP) :hash-map
    (= tag Tag/HASH_SET) :hash-set
    (= tag Tag/COUNTED_HASH_MAP) :counted-hash-map
    (= tag Tag/COUNTED_HASH_SET) :counted-hash-set
    (= tag Tag/SORTED_MAP) :sorted-map
    (= tag Tag/SORTED_SET) :sorted-set
    (= tag Tag/KV_PAIR) :kv-pair
    (= tag Tag/SORTED_KV_PAIR) :sorted-kv-pair
    (= tag Tag/BYTES) :bytes
    (= tag Tag/SHORT_BYTES) :short-bytes
    (= tag Tag/UINT) :uint
    (= tag Tag/INT) :int
    (= tag Tag/FLOAT) :float
    :else :unknown))

(defn fmt-tag-keyword [v]
  (cond
    (keyword? v) :keyword
    (boolean? v) :boolean
    (integer? v) :key-integer
    (char? v) :char
    (instance? java.util.UUID v) :uuid
    (instance? java.time.Instant v) :inst
    (instance? java.util.Date v) :date
    (string? v) :string))

;; map of logical tag -> string used as formatTag in the Bytes record.
(def fmt-tag-value
  {:keyword     "kw"
   :boolean     "bl"
   :key-integer "ki"
   :char        "ch"
   :uuid        "uu"
   :inst        "in"
   :date        "da"
   :bytes       "by"
   :string      "st"})

(def true-str "#t")
(def false-str "#f")

(defn ^Database$Bytes database-bytes
  ([^String s]
   (Database$Bytes. s))
  ([^String s ^String tag]
   (Database$Bytes. s tag)))

(defn ^String keyname [key]
  (if (keyword? key)
    (if (namespace key)
      (str (namespace key) "/" (name key))
      (name key))
    key))

;; Version the Clojure key encoding, not just the underlying SHA-1 digest.
;; Unversioned files used printer-dependent hashes and cannot be reopened
;; safely with the canonical encoding. Compaction preserves this header ID.
(def key-hash-format-id
  (Hasher/stringToId "clj1"))

(defn clojure-key-hashing?
  "True when the header of `jdb` says its keys use the Clojure encoding (clj1).
  Any other header means the raw string hashing shared with other languages."
  [^Database jdb]
  (= key-hash-format-id (.hashId (.-header jdb))))

(defn- raw-key-bytes
  "The bytes a hash map key or set member `v` hashes as in a compat file, or nil
  when such a file cannot hold it. Other languages hash the bytes of a key and
  not its format tag."
  ^bytes [v]
  (cond
    (string? v)               (.getBytes ^String v StandardCharsets/UTF_8)
    (bytes? v)                v
    (instance? TaggedBytes v) (.-bytes ^TaggedBytes v)))

(defn db-key-hash
  "Returns the stable hash of key `v`, using an independent engine digest.

  The file's header picks the hashing. A file that is not clj1 (see
  `clojure-key-hashing?`) hashes a string as its raw UTF-8 bytes, as the Java
  library's `put(String)` does, and a byte array or TaggedBytes as its bytes. It
  throws IllegalArgumentException for everything else, since other languages could
  not look such a key up.

  In a clj1 file, nil hashes to all-zero bytes. Collections and doubles use the
  canonical encoding in `xitdb.util.key-hash`, which is type-aware and independent
  of printer settings and iteration order. The remaining scalar key types hash
  their format tag followed by a text form: epoch milliseconds for Date and
  `str` for everything else. Throws IllegalArgumentException for other types."
  ^bytes [^Database jdb v]
  (cond
    (not (clojure-key-hashing? jdb))
    (if-let [raw (raw-key-bytes v)]
      (.hash jdb ^bytes raw)
      (throw (IllegalArgumentException.
               (str "Compat mode only supports string and byte array map keys and set members, got: "
                    (pr-str (type v))))))

    (nil? v)
    (byte-array (.hashSize (.-header jdb)))

    (or (coll? v) (double? v))
    (key-hash/value-hash jdb v)

    :else
    (let [fmt-tag (or (some-> v fmt-tag-keyword fmt-tag-value)
                      (throw (IllegalArgumentException. (str "Unsupported key type: " (type v)))))
          text    (if (instance? java.util.Date v)
                    (str (key-hash/date-millis v))
                    (str v))]
      (.hash jdb
        (reify Database$HashFunction
          (update [_ digest]
            (.update ^MessageDigest digest (.getBytes ^String fmt-tag "UTF-8"))
            (.update ^MessageDigest digest (.getBytes text "UTF-8"))))))))

(defn db-lookup-hash
  "The hash for reading or removing key `v`, or nil when the file cannot hold it.
  Only a key that is neither a string nor bytes gives nil, in a compat file, so
  those lookups find nothing and those removals do nothing. In a clj1 file this is
  exactly `db-key-hash`, including its IllegalArgumentException for unsupported
  types."
  ^bytes [^Database jdb v]
  (when (or (raw-key-bytes v) (clojure-key-hashing? jdb))
    (db-key-hash jdb v)))

(defn db-sorted-key-encode
  "Returns the bytes sorted-map key or sorted-set member `v` is stored under.

  A file that is not clj1 (see `clojure-key-hashing?`) stores a string as its raw
  UTF-8 bytes, as the Java library's `WriteSortedMap.put(String)` does, and a byte
  array as it is. It throws IllegalArgumentException for everything else. Raw and
  tagged strings sort the same way, since the codec's string tag is one constant leading byte.

  A clj1 file uses the order-preserving codec of `sorted-key/encode-key`."
  ^bytes [^Database jdb v]
  (if (clojure-key-hashing? jdb)
    (sorted-key/encode-key v)
    (or (sorted-key/compat-sort-bytes v)
        (throw (IllegalArgumentException.
                 (str "Compat mode only supports string and byte array sorted map keys and sorted set members, got: "
                      (pr-str (type v))))))))

(defn db-sorted-key-lookup
  "The bytes for reading or removing sorted key `v`, or nil when the file cannot
  hold it. Only a key that is neither a string nor a byte array gives nil, in a
  compat file, so those lookups find nothing and those removals do nothing, as with
  `db-lookup-hash`. In a clj1 file this is exactly `db-sorted-key-encode`, including its exceptions."
  ^bytes [^Database jdb v]
  (when (or (sorted-key/compat-sort-bytes v) (clojure-key-hashing? jdb))
    (db-sorted-key-encode jdb v)))

(defn db-sorted-comparator
  "The comparator matching the on-disk order of sorted keys in `jdb`:
  `sorted-key/key-comparator` in a clj1 file, `sorted-key/compat-key-comparator`
  otherwise, under which a key the file cannot hold sorts before the others."
  ^java.util.Comparator [^Database jdb]
  (if (clojure-key-hashing? jdb)
    sorted-key/key-comparator
    sorted-key/compat-key-comparator))

(defn db-sorted-key-decode
  "Turns stored sorted key bytes back into the key: `sorted-key/decode-key` in a
  clj1 file. In a compat file, a string, or the byte array itself when it is not
  valid UTF-8."
  [^Database jdb ^bytes ba]
  (if (clojure-key-hashing? jdb)
    (sorted-key/decode-key ba)
    (raw-bytes/string-or-bytes ba)))

(def ^:private ^BigInteger uint-limit
  "One more than the largest integer a UINT slot holds, 2^64."
  (.shiftLeft BigInteger/ONE 64))

(defn- integer->data
  "The engine value for integer `v`. Integers are stored signed, except where
  that would change what another language wrote or could not hold the value:
  a non-negative integer stays unsigned when `keep-uint?` is true, and one from
  2^63 up to 2^64-1 is always unsigned. The latter is passed as a ready slot,
  since the engine's `Uint` only takes a non-negative long."
  [v keep-uint?]
  (cond
    (<= Long/MIN_VALUE v Long/MAX_VALUE)
    (let [n (long v)]
      (if (and keep-uint? (not (neg? n)))
        (Database$Uint. n)
        (Database$Int. n)))

    (and (pos? v) (< v uint-limit))
    (Slot. (.longValue (biginteger v)) Tag/UINT)

    :else
    (throw (IllegalArgumentException.
             (str "Integer out of range: " v
                  ". xitdb stores integers from -2^63 to 2^64-1.")))))

(defn read-uint
  "Reads the UINT at `cursor`: a long, or a BigInt from 2^63 up."
  [^ReadCursor cursor]
  (let [n (.value (.slot cursor))]
    (if (neg? n)
      (bigint (.add (biginteger n) uint-limit))
      n)))

(defn- bytes->data
  "The engine value for byte array `ba`. Bytes read back as a string when they
  are valid UTF-8, since nothing else tells the two apart, so such an array gets
  a format tag that does. Other arrays need none and are stored untagged."
  [^bytes ba]
  (if (raw-bytes/utf8-string ba)
    (Database$Bytes. ba (raw-bytes/tag->bytes (fmt-tag-value :bytes)))
    (Database$Bytes. ba)))

(defn ^Slot primitive-for
  "Converts a Clojure primitive value to its corresponding XitDB representation.
  Handles strings, keywords, integers, booleans, floats and byte arrays.
  Throws an IllegalArgumentException for unsupported types."
  [v]
  (cond

    (or (nil? v) (instance? Slot v))
    v

    (string? v)
    (database-bytes v)

    (keyword? v)
    (database-bytes (keyname v) (fmt-tag-value :keyword))

    (integer? v)
    (integer->data v false)

    (boolean? v)
    (database-bytes (if v true-str false-str) (fmt-tag-value :boolean))

    (double? v)
    (Database$Float. v)

    (char? v)
    (database-bytes (str v) (fmt-tag-value :char))

    (instance? java.util.UUID v)
    (database-bytes (str v) (fmt-tag-value :uuid))

    (instance? java.time.Instant v)
    (database-bytes (str v) (fmt-tag-value :inst))

    (instance? java.util.Date v)
    (database-bytes (str (.toInstant ^java.util.Date v)) (fmt-tag-value :date))

    (bytes? v)
    (bytes->data v)

    (instance? TaggedBytes v)
    (Database$Bytes. ^bytes (.-bytes ^TaggedBytes v) (raw-bytes/tag->bytes (.-tag ^TaggedBytes v)))

    :else
    (throw (IllegalArgumentException. (str "Unsupported type: " (type v) v)))))

(declare ^WriteCursor map->WriteHashMapCursor!)
(declare ^WriteCursor coll->ArrayListCursor!)
(declare ^WriteCursor list->LinkedArrayListCursor!)
(declare ^WriteCursor set->WriteCursor!)
(declare ^WriteCursor sorted-map->WriteSortedMapCursor!)
(declare ^WriteCursor sorted-set->WriteSortedSetCursor!)

(defn default-sorted-comparator?
  "True if `coll` (a PersistentTreeMap or PersistentTreeSet) is ordered in a way
  the engine can honour with its fixed unsigned byte ordering: either Clojure's
  natural ordering (no custom comparator), `sorted-key/key-comparator` or
  `sorted-key/compat-key-comparator`, which *are* that byte ordering and are what
  `materialize` stamps onto the collections it rebuilds (see
  `db-sorted-comparator`). Any other custom comparator is rejected."
  [coll]
  (let [cmp (.comparator ^clojure.lang.Sorted coll)]
    (or (identical? clojure.lang.RT/DEFAULT_COMPARATOR cmp)
        (identical? sorted-key/key-comparator cmp)
        (identical? sorted-key/compat-key-comparator cmp))))

(defn- ^Database slotted-database
  "The engine handle a Slotted value was read through, or nil when unknown."
  [v]
  (cond
    (instance? ReadCursor v) (.-db ^ReadCursor v)
    (instance? ReadHashMap v) (.-db ^ReadCursor (.-cursor ^ReadHashMap v))
    (instance? ReadHashSet v) (.-db ^ReadCursor (.-cursor ^ReadHashSet v))
    (instance? ReadArrayList v) (.-db ^ReadCursor (.-cursor ^ReadArrayList v))
    (instance? ReadLinkedArrayList v) (.-db ^ReadCursor (.-cursor ^ReadLinkedArrayList v))
    (instance? ReadSortedMap v) (.-db ^ReadCursor (.-cursor ^ReadSortedMap v))
    (instance? ReadSortedSet v) (.-db ^ReadCursor (.-cursor ^ReadSortedSet v))))

(defn ^Slot slot-of!
  "The slot of Slotted `v`, for writing through `cursor`. A slot is an offset
  into the storage of the database it was read from, so it is only meaningful
  in that same database; anything else is refused before it can be committed."
  [^WriteCursor cursor ^Slotted v]
  (when-let [source-db (slotted-database v)]
    (when-not (db-context/same-database? (.-db cursor) source-db)
      (throw (IllegalArgumentException.
               (str "Cannot write a value that belongs to a different database. "
                    "Values read from an xitdb database are pointers into its storage; "
                    "call xitdb.db/materialize on the value first to copy it.")))))
  (.slot v))

(defn ^Slot v->slot!
  "Converts a value to a XitDB slot.
  Handles WriteArrayList and WriteHashMap instances directly.
  Recursively processes Clojure maps and collections.
  Falls back to primitive conversion for other types.

  An integer that replaces an unsigned one stays unsigned while it is not
  negative. Other languages write unsigned integers and read them with a method
  that refuses signed ones, so updating one with `inc` must not change its kind.

  Branch order matters. XITDB* wrapper types are also `map?`/`set?`/
  `sequential?`, so they are unwrapped to the underlying Slotted first or they
  would be deep-copied through the generic branches (and a sorted map/set would
  come back as a hash one). Likewise a sorted map/set is checked before the
  generic hash-map/hash-set branch that would otherwise shadow it."
  [^WriteCursor cursor v]
  (cond

    (validation/lazy-seq? v)
    (throw (IllegalArgumentException. "Lazy sequences can be infinite and not allowed!"))

    (common/wrapper? v)
    (v->slot! cursor (common/-unwrap v))

    (instance? Slotted v)
    (slot-of! cursor v)

    ;; A sorted map is also `map?`, so it MUST be checked before the generic
    ;; hash-map branch or it would be shadowed and stored as a hash map.
    (instance? PersistentTreeMap v)
    (do
      (when-not (default-sorted-comparator? v)
        (throw (IllegalArgumentException.
                 "sorted-map-by with a custom comparator is not supported; only natural ordering is allowed.")))
      (.write cursor nil)
      (.slot (sorted-map->WriteSortedMapCursor! cursor v)))

    (map? v)
    (do
      (.write cursor nil)
      (.slot (map->WriteHashMapCursor! cursor v)))

    (validation/list-or-cons? v)
    (do
      (.write cursor nil)
      (.slot (list->LinkedArrayListCursor! cursor v)))

    ;; A sorted set is also `set?`, so it MUST be checked before the generic
    ;; hash-set branch or it would be shadowed and stored as a hash set.
    (instance? PersistentTreeSet v)
    (do
      (when-not (default-sorted-comparator? v)
        (throw (IllegalArgumentException.
                 "sorted-set-by with a custom comparator is not supported; only natural ordering is allowed.")))
      (.write cursor nil)
      (.slot (sorted-set->WriteSortedSetCursor! cursor v)))

    (set? v)
    (do
      (.write cursor nil)
      (.slot (set->WriteCursor! cursor v)))

    (or (validation/vector-or-chunked? v)
        ;; any other List implementations should just be an ArrayList
        (instance? java.util.List v))
    (do
      (.write cursor nil)
      (.slot (coll->ArrayListCursor! cursor v)))

    (integer? v)
    (integer->data v (= Tag/UINT (some-> cursor .slot .tag)))

    :else
    (primitive-for v)))

(def ^:dynamic *debug?* false)

(defn ^WriteCursor coll->ArrayListCursor!
  "Converts a Clojure collection to a XitDB ArrayList cursor.
  Handles nested maps and collections recursively.
  Returns the cursor of the created WriteArrayList.

  Sorted maps/sets and XITDB wrappers are also `map?`/`set?`/`sequential?`,
  so they are delegated to `v->slot!` (which checks those types first) before
  the generic hash branches."
  [^WriteCursor cursor coll]
  (when *debug?* (println "Write array" (type coll)))
  (let [write-array (WriteArrayList. cursor)]
    (doseq [v coll]
      ;; A lazy seq is also a java.util.List, so reject it before that branch.
      (validation/validate-not-lazy-seq v)
      (cond
        (or (common/wrapper? v)
            (instance? Slotted v)
            (instance? PersistentTreeMap v)
            (instance? PersistentTreeSet v))
        (let [v-cursor (.appendCursor write-array)]
          (.write v-cursor (v->slot! v-cursor v)))

        (map? v)
        (let [v-cursor (.appendCursor write-array)]
          (map->WriteHashMapCursor! v-cursor v))

        (validation/list-or-cons? v)
        (let [v-cursor (.appendCursor write-array)]
          (list->LinkedArrayListCursor! v-cursor v))

        (set? v)
        (let [v-cursor (.appendCursor write-array)]
          (set->WriteCursor! v-cursor v))

        (or (validation/vector-or-chunked? v)
            (instance? java.util.List v))
        (let [v-cursor (.appendCursor write-array)]
          (coll->ArrayListCursor! v-cursor v))

        :else
        (.append write-array (primitive-for v))))
    (.-cursor write-array)))

(defn ^WriteCursor list->LinkedArrayListCursor!
  "Converts a Clojure list or seq-like collection to a XitDB LinkedArrayList cursor.
   Optimized for sequential access collections rather than random access ones.

  Sorted maps/sets and XITDB wrappers are also `map?`/`set?`/`sequential?`,
  so they are delegated to `v->slot!` (which checks those types first) before
  the generic hash branches."
  [^WriteCursor cursor coll]
  (when *debug?* (println "Write list" (type coll)))
  (let [write-list (WriteLinkedArrayList. cursor)]
    (doseq [v coll]
      (when *debug?* (println "v=" v))
      (cond
        (or (common/wrapper? v)
            (instance? Slotted v)
            (instance? PersistentTreeMap v)
            (instance? PersistentTreeSet v))
        (let [v-cursor (.appendCursor write-list)]
          (.write v-cursor (v->slot! v-cursor v)))

        (map? v)
        (let [v-cursor (.appendCursor write-list)]
          (map->WriteHashMapCursor! v-cursor v))

        (validation/lazy-seq? v)
        (throw (IllegalArgumentException. "Lazy sequences can be infinite and not allowed !"))

        (validation/list-or-cons? v)
        (let [v-cursor (.appendCursor write-list)]
          (list->LinkedArrayListCursor! v-cursor v))

        (set? v)
        (let [v-cursor (.appendCursor write-list)]
          (set->WriteCursor! v-cursor v))

        (validation/vector-or-chunked? v)
        (let [v-cursor (.appendCursor write-list)]
          (coll->ArrayListCursor! v-cursor v))

        :else
        (.append write-list (primitive-for v))))
    (.-cursor write-list)))

(defn ^WriteCursor map->WriteHashMapCursor!
  "Writes a Clojure map to a XitDB WriteHashMap.
  The map is counted in a clj1 file and plain otherwise, since plain is what other
  languages' `ReadHashMap` expects. Returns the cursor of the created WriteHashMap."
  [^WriteCursor cursor m]
  (let [^WriteHashMap whm (if (clojure-key-hashing? (.-db cursor))
                            (WriteCountedHashMap. cursor)
                            (WriteHashMap. cursor))]
    (doseq [[k v] m]
      (let [hash-value (db-key-hash (-> cursor .db) k)
            key-cursor (.putKeyCursor whm hash-value)
            cursor     (.putCursor whm hash-value)]
        (.writeIfEmpty key-cursor (v->slot! key-cursor k))
        (.write cursor (v->slot! cursor v))))
    (.-cursor whm)))

(defn ^WriteCursor sorted-map->WriteSortedMapCursor!
  "Writes a Clojure sorted map `m` to a XitDB WriteSortedMap.
  Keys are encoded for the file's mode (see `db-sorted-key-encode`); values are
  written recursively via `v->slot!`. Returns the cursor of the created
  WriteSortedMap."
  [^WriteCursor cursor m]
  (let [wsm (WriteSortedMap. cursor)
        db  (.-db cursor)]
    (doseq [[k v] m]
      (let [value-cursor (.putCursor wsm (db-sorted-key-encode db k))]
        (.write value-cursor (v->slot! value-cursor v))))
    (.-cursor wsm)))

(defn ^WriteCursor sorted-set->WriteSortedSetCursor!
  "Writes a Clojure sorted set `s` to a XitDB WriteSortedSet.
  Members are encoded for the file's mode (see `db-sorted-key-encode`). Returns
  the cursor of the created WriteSortedSet."
  [^WriteCursor cursor s]
  (let [wss (WriteSortedSet. cursor)
        db  (.-db cursor)]
    (doseq [member s]
      (.put wss (db-sorted-key-encode db member)))
    (.-cursor wss)))

(defn ^WriteCursor set->WriteCursor!
  "Writes a Clojure set `s` to a XitDB WriteHashSet.
  The set is counted in a clj1 file and plain otherwise, since plain is what other
  languages' `ReadHashSet` expects. Returns the cursor of the created WriteHashSet."
  [^WriteCursor cursor s]
  (let [db  (-> cursor .db)
        ^WriteHashSet whm (if (clojure-key-hashing? db)
                            (WriteCountedHashSet. cursor)
                            (WriteHashSet. cursor))]
    (doseq [v s]
      (let [hash-code (db-key-hash db v)
            cursor    (.putCursor whm hash-code)]
        (.writeIfEmpty cursor (v->slot! cursor v))))
    (.-cursor whm)))

(defn read-bytes-with-format-tag
  "Reads a `BYTES` value at `cursor` and converts it to a Clojure type.
  Checks the `formatTag` at cursor to determine the type encoded in the bytes object and
  converts the value to the respective Clojure type (eg. keyword, boolean, instant, date).
  Supported types are in the global constant `fmt-tag-value`.
  Without a format tag, returns a string, or a byte array when the value is not
  valid UTF-8. A tag that is not in `fmt-tag-value` belongs to another
  application, so the value comes back as a TaggedBytes that keeps it.
  Text is decoded as UTF-8, the encoding it is written in, never with the JVM
  default charset."
  [^ReadCursor cursor]
  (let [bytes-obj (.readBytesObject cursor nil)
        value     ^bytes (.value bytes-obj)
        fmt-tag   (some-> (.formatTag bytes-obj) raw-bytes/bytes->tag)
        str       (when fmt-tag (String. value StandardCharsets/UTF_8))]
    (cond
      (nil? fmt-tag)
      (raw-bytes/string-or-bytes value)

      (= fmt-tag (fmt-tag-value :keyword))
      (keyword str)

      (= fmt-tag (fmt-tag-value :boolean))
      (= str true-str)

      (= fmt-tag (fmt-tag-value :key-integer))
      (Integer/parseInt str)

      (= fmt-tag (fmt-tag-value :char))
      (.charAt str 0)

      (= fmt-tag (fmt-tag-value :uuid))
      (java.util.UUID/fromString str)

      (= fmt-tag (fmt-tag-value :inst))
      (java.time.Instant/parse str)

      (= fmt-tag (fmt-tag-value :date))
      (java.util.Date/from
        (java.time.Instant/parse str))

      (= fmt-tag (fmt-tag-value :bytes))
      value

      (= fmt-tag (fmt-tag-value :string))
      str

      :else
      (raw-bytes/tagged-bytes fmt-tag value))))

(defn map-write-cursor
  "Gets a write cursor for the specified key in a WriteHashMap.
  Creates the key if it doesn't exist."
  [^WriteHashMap whm key]
  (let [key-hash (db-key-hash (-> whm .cursor .db) key)]
    (.putCursor whm key-hash)))

(defn ^WriteCursor map-write-cursor-storing-key!
  "Like `map-write-cursor`, but also stores `key` itself when the entry is
  new. The hash-only `putCursor` never writes the key, so without this a
  keypath write to an absent key would leave a keyless entry behind."
  [^WriteHashMap whm key]
  (let [key-hash   (db-key-hash (-> whm .cursor .db) key)
        key-cursor (.putKeyCursor whm key-hash)]
    (.writeIfEmpty key-cursor (v->slot! key-cursor key))
    (.putCursor whm key-hash)))

(defn array-list-write-cursor
  "Returns a cursor to slot i in the array list.
  Throws if index is out of bounds."
  [^WriteArrayList wal i]
  (validation/validate-index-bounds i (.count wal) "Array list write cursor")
  (.putCursor wal i))

(defn linked-array-list-write-cursor
  [^WriteLinkedArrayList wlal i]
  (validation/validate-index-bounds i (.count wlal) "Linked array list write cursor")
  (.putCursor wlal i))

(defn ^WriteCursor write-cursor-for-key
  "Returns a write cursor to `current-key` inside the collection at `cursor`,
  creating the entry when it is absent (for hash maps the key itself is stored
  too, see `map-write-cursor-storing-key!`).

  Sets have no member cursor: a set member is its own key. A hash-set member
  lives under the hash of its value and a sorted-set member is an immutable
  B-tree key, so writing a different value through a member cursor would leave
  the member filed under the wrong hash/key. Both throw IllegalArgumentException;
  membership changes go through conj/disj on the set itself."
  [^WriteCursor cursor current-key]
  (let [value-tag (some-> cursor .slot .tag)]
    (cond
      (= value-tag Tag/HASH_MAP)
      (map-write-cursor-storing-key! (WriteHashMap. cursor) current-key)

      (= value-tag Tag/COUNTED_HASH_MAP)
      (map-write-cursor-storing-key! (WriteCountedHashMap. cursor) current-key)

      (= value-tag Tag/SORTED_MAP)
      (.putCursor (WriteSortedMap. cursor) (db-sorted-key-encode (.-db cursor) current-key))

      (contains? #{Tag/HASH_SET Tag/COUNTED_HASH_SET} value-tag)
      (throw (IllegalArgumentException.
               (format (str "Cannot get a write cursor to set member '%s': "
                            "set members are immutable keys. Use conj/disj "
                            "on the set itself to change membership.")
                       current-key)))

      (= value-tag Tag/SORTED_SET)
      (throw (IllegalArgumentException.
               (format (str "Cannot get a write cursor to sorted-set member '%s': "
                            "sorted-set members are immutable keys. Use conj/disj "
                            "on the sorted set itself to change membership.")
                       current-key)))

      (= value-tag Tag/ARRAY_LIST)
      (array-list-write-cursor (WriteArrayList. cursor) current-key)

      (= value-tag Tag/LINKED_ARRAY_LIST)
      (linked-array-list-write-cursor (WriteLinkedArrayList. cursor) current-key)

      :else
      (throw (IllegalArgumentException.
               (format "Cannot get cursor to key '%s' for value with tag '%s'" current-key (xit-tag->keyword value-tag)))))))

(defn ^WriteCursor keypath-cursor
  "Recursively goes to keypath and returns the write cursor"
  [^WriteCursor cursor keypath]
  (if (empty? keypath)
    cursor
    (loop [cursor cursor
           [current-key & remaining-keys] keypath]
      (let [new-cursor (write-cursor-for-key cursor current-key)]
        (if (empty? remaining-keys)
          new-cursor
          (recur new-cursor remaining-keys))))))
