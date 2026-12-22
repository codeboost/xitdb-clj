(ns xitdb.util.sorted-key
  "Order-preserving, reversible key codec for on-disk sorted maps/sets.

  Unlike hash maps (which SHA-1-hash their keys), sorted collections store the
  real key bytes so they can be recovered on read and compared by the engine's
  unsigned lexicographic byte comparison (`Arrays.compareUnsigned`). The codec
  must therefore be:

    1. reversible  - `decode-key (encode-key k)` == k
    2. order-preserving - `sign(compareUnsigned (encode a) (encode b))`
                          == `sign(compare a b)` for any two keys.

  Every encoding carries a leading 1-byte type tag. The tag both identifies the
  type on decode and establishes a total order across types, so heterogeneous
  keys never throw.

  Supported key types: string, keyword, boolean, char, long, double, UUID,
  Instant and Date. Strings encode as their UTF-8 bytes (already code-point
  ordered); keywords use a flag + namespace + name layout so they sort like
  Clojure's default comparator (see `keyword->bytes`); numeric/temporal/UUID
  keys use order-preserving big-endian encodings."
  (:import
    [java.io ByteArrayOutputStream]
    [java.nio ByteBuffer]
    [java.nio.charset StandardCharsets]
    [java.time Instant]
    [java.util Date]))

;; Type tags. Ordering of the tag values defines the cross-type order; they are
;; intentionally sparse to leave room for additional types in later slices.
;; Current cross-type order (by ascending tag byte):
;;   boolean (0x08) < number (0x10) < instant (0x18) < date (0x19)
;;   < char (0x1E) < string (0x20) < keyword (0x21) < uuid (0x28)
;; Longs and doubles share the single `tag-number` so they interleave by numeric
;; value (see `number-body`) instead of being split into two adjacent ranges.
(def ^:const tag-boolean (int 0x08))
(def ^:const tag-number  (int 0x10))
(def ^:const tag-instant (int 0x18))
(def ^:const tag-date    (int 0x19))
(def ^:const tag-char    (int 0x1E))
(def ^:const tag-string  (int 0x20))
(def ^:const tag-keyword (int 0x21))
(def ^:const tag-uuid    (int 0x28))

;; Numeric subtype byte (the body byte right after the 8-byte sort key).
;; `num-long` sorts before `num-double`, so a long and a double of equal numeric
;; value order deterministically (long first); it is only ever consulted as a
;; tie-breaker between values that share a sort key.
(def ^:const num-long   (int 0x00))
(def ^:const num-double (int 0x01))

(defn- ^bytes utf8 [^String s]
  (.getBytes s StandardCharsets/UTF_8))

(defn- ^bytes tagged [tag ^bytes body]
  (let [out (ByteArrayOutputStream. (inc (alength body)))]
    (.write out (int tag))
    (.write out body 0 (alength body))
    (.toByteArray out)))

(defn- ^bytes long->bytes
  "8-byte big-endian with the sign bit flipped, so signed longs sort correctly
  under unsigned byte comparison (negatives before positives)."
  [^long n]
  (let [buf (doto (ByteBuffer/allocate 8) (.putLong (bit-xor n Long/MIN_VALUE)))]
    (.array buf)))

(defn- bytes->long
  "Inverse of `long->bytes`. Reads 8 big-endian bytes starting at `off`."
  [^bytes ba off]
  (bit-xor (.getLong (ByteBuffer/wrap ba (int off) 8)) Long/MIN_VALUE))

(defn- ^bytes double->bytes
  "IEEE-754 8-byte big-endian with an order-preserving bit flip: if the sign bit
  is set, flip all bits; otherwise flip only the sign bit. This makes doubles
  sort numerically under unsigned byte comparison. NaN is rejected by
  `encode-key` (its ordering is undefined), so it never reaches here."
  [^double d]
  (let [bits (Double/doubleToLongBits d)
        flipped (if (neg? bits)
                  (bit-not bits)
                  (bit-or bits Long/MIN_VALUE))
        buf (doto (ByteBuffer/allocate 8) (.putLong flipped))]
    (.array buf)))

(defn- bytes->double
  "Inverse of `double->bytes`. Reads 8 big-endian bytes starting at `off`."
  [^bytes ba off]
  (let [flipped (.getLong (ByteBuffer/wrap ba (int off) 8))
        bits (if (neg? flipped)
               (bit-and flipped Long/MAX_VALUE)
               (bit-not flipped))]
    (Double/longBitsToDouble bits)))

(defn- ^bytes number-body
  "Order-preserving, reversible body shared by long and double keys, so the two
  types interleave by numeric value in one space.

  Layout (17 bytes, after the type tag):
    [8-byte sort key][1-byte subtype][8-byte exact value]

  The sort key is the value rendered through `double->bytes`, so unsigned byte
  comparison of two sort keys matches numeric comparison to double precision
  (~53 significant bits). The `subtype` byte (long < double) and the exact 8
  bytes break ties between values that share a sort key, keeping the order total
  and making the original long/double recoverable on decode.

  Caveat: because the sort key has double precision, two values that differ only
  beyond 2^53 *and* have different types (one long, one double) can order by the
  tie-break rather than strictly by value. Same-type ordering is always exact."
  [subtype ^bytes sortkey ^bytes exact]
  (let [out (ByteArrayOutputStream. 17)]
    (.write out sortkey 0 8)
    (.write out (int subtype))
    (.write out exact 0 8)
    (.toByteArray out)))

(defn- decode-number
  "Inverse of `number-body`. The subtype byte is at offset 9 (1 type tag + 8
  sort-key bytes) and the exact value occupies the 8 bytes at offset 10."
  [^bytes ba]
  (if (= (bit-and (int (aget ba 9)) 0xff) num-long)
    (bytes->long ba 10)
    (bytes->double ba 10)))

(defn- ^bytes instant->bytes
  "12 bytes: epoch-second (8-byte big-endian, sign-flipped so negative epochs
  sort first) followed by nano-of-second (4-byte big-endian; always 0..1e9-1, so
  unsigned order is chronological). Byte order therefore equals chronological
  order across the full Instant range."
  [^Instant i]
  (let [buf (doto (ByteBuffer/allocate 12)
              (.putLong (bit-xor (.getEpochSecond i) Long/MIN_VALUE))
              (.putInt (int (.getNano i))))]
    (.array buf)))

(defn- ^Instant bytes->instant [^bytes ba off]
  (let [bb   (ByteBuffer/wrap ba (int off) 12)
        secs (bit-xor (.getLong bb) Long/MIN_VALUE)
        nano (.getInt bb)]
    (Instant/ofEpochSecond secs nano)))

(defn- ^bytes date->bytes
  "8-byte big-endian epoch-millis with the sign bit flipped, so pre-epoch dates
  sort before the epoch. Byte order equals chronological order."
  [^Date d]
  (let [buf (doto (ByteBuffer/allocate 8)
              (.putLong (bit-xor (.getTime d) Long/MIN_VALUE)))]
    (.array buf)))

(defn- ^Date bytes->date [^bytes ba off]
  (Date. (bit-xor (.getLong (ByteBuffer/wrap ba (int off) 8)) Long/MIN_VALUE)))

;; Keyword presence-of-namespace flag (the first body byte). 0 sorts before 1,
;; so non-namespaced keywords sort before namespaced ones, matching Clojure's
;; default comparator (clojure.lang.Symbol.compareTo).
(def ^:const kw-no-ns  (int 0x00))
(def ^:const kw-has-ns (int 0x01))

(defn- keyword->bytes
  "Order-preserving, collision-free encoding of a keyword, matching Clojure's
  default comparator: non-namespaced keywords sort before namespaced ones, then
  by namespace, then by name.

  Layout (after the type tag): a flag byte, then the parts.
    - no namespace : `kw-no-ns`  ++ name-utf8
    - namespaced   : `kw-has-ns` ++ ns-utf8 ++ 0x00 ++ name-utf8

  The 0x00 separator can never appear inside UTF-8 keyword text (NUL is not a
  legal keyword character), so it sorts below every namespace byte and cleanly
  delimits namespace from name. The flag byte also keeps `(keyword nil \"a/b\")`
  (no namespace, name \"a/b\") distinct from `:a/b` (namespace \"a\", name
  \"b\"), which would otherwise both flatten to \"a/b\"."
  ^bytes [k]
  (let [out (ByteArrayOutputStream.)
        ns  (namespace k)
        nm  ^bytes (utf8 (name k))]
    (if ns
      (let [nsb ^bytes (utf8 ns)]
        (.write out kw-has-ns)
        (.write out nsb 0 (alength nsb))
        (.write out (int 0x00))
        (.write out nm 0 (alength nm)))
      (do
        (.write out kw-no-ns)
        (.write out nm 0 (alength nm))))
    (.toByteArray out)))

(defn encode-key
  "Encodes Clojure key `k` to an order-preserving, reversible byte array."
  ^bytes [k]
  (cond
    (boolean? k)
    (tagged tag-boolean (byte-array [(if k (byte 1) (byte 0))]))

    ;; A char is one unsigned 16-bit UTF-16 code unit, so 2 big-endian bytes
    ;; already sort in Clojure's (numeric) char order.
    (char? k)
    (let [c (int (.charValue ^Character k))]
      (tagged tag-char (byte-array [(byte (unchecked-byte (bit-shift-right c 8)))
                                    (byte (unchecked-byte (bit-and c 0xff)))])))

    (string? k)
    (tagged tag-string (utf8 k))

    (keyword? k)
    (tagged tag-keyword (keyword->bytes k))

    (integer? k)
    (let [n (try
              (long k)
              (catch IllegalArgumentException _
                (throw (IllegalArgumentException.
                         (str "Integer sorted-map key out of range: " k
                              ". Sorted collections encode integer keys as signed "
                              "64-bit longs, so keys must be within "
                              "[" Long/MIN_VALUE ", " Long/MAX_VALUE "].")))))]
      (tagged tag-number
              (number-body num-long (double->bytes (double n)) (long->bytes n))))

    (float? k)
    (let [d (double k)]
      (when (Double/isNaN d)
        (throw (IllegalArgumentException.
                 "NaN is not a valid sorted-map key (ordering undefined)")))
      (tagged tag-number
              (number-body num-double (double->bytes d) (double->bytes d))))

    ;; UUID.compareTo (which clojure.core/compare delegates to) compares the
    ;; two internal longs as SIGNED values, so each half gets the same
    ;; sign-bit flip as long keys — NOT raw RFC-4122 byte order.
    (instance? java.util.UUID k)
    (let [^java.util.UUID u k
          out (ByteArrayOutputStream. 16)
          msb ^bytes (long->bytes (.getMostSignificantBits u))
          lsb ^bytes (long->bytes (.getLeastSignificantBits u))]
      (.write out msb 0 8)
      (.write out lsb 0 8)
      (tagged tag-uuid (.toByteArray out)))

    (instance? Instant k)
    (tagged tag-instant (instant->bytes k))

    ;; Exact java.util.Date only: subclasses like java.sql.Timestamp carry
    ;; sub-millisecond precision that the epoch-millis encoding would silently
    ;; drop, and would decode back as a plain Date anyway.
    (instance? Date k)
    (if (= Date (class k))
      (tagged tag-date (date->bytes k))
      (throw (IllegalArgumentException.
               (str "Unsupported sorted-map key type: " (type k)
                    ". java.util.Date subclasses can silently lose precision; "
                    "convert the key to a java.time.Instant instead."))))

    :else
    (throw (IllegalArgumentException.
             (str "Unsupported sorted-map key type: "
                  (if (nil? k) "nil" (type k)))))))

(defn- ^String utf8-body [^bytes ba]
  (String. ba 1 (dec (alength ba)) StandardCharsets/UTF_8))

(defn- decode-keyword
  "Inverse of `keyword->bytes`. `ba[0]` is the type tag, `ba[1]` is the
  namespace-presence flag, the remainder is the part(s)."
  [^bytes ba]
  (let [flag (bit-and (int (aget ba 1)) 0xff)]
    (if (= flag kw-no-ns)
      ;; Use the 2-arg form with a nil namespace so a name containing \"/\"
      ;; is not re-parsed into a namespace (which would corrupt the key).
      (keyword nil (String. ba 2 (- (alength ba) 2) StandardCharsets/UTF_8))
      (let [sep (loop [i 2]
                  (if (zero? (aget ba i)) i (recur (inc i))))
            ns  (String. ba (int 2) (int (- sep 2)) StandardCharsets/UTF_8)
            nm  (String. ba (int (inc sep)) (int (- (alength ba) (inc sep))) StandardCharsets/UTF_8)]
        (keyword ns nm)))))

(def key-comparator
  "A `java.util.Comparator` consistent with the engine's natural ordering:
  compares two keys by `Arrays.compareUnsigned` over their encoded bytes. Use
  this (not `clojure.core/compare`) so `subseq`/`rsubseq` bound checks agree with
  on-disk order across all supported types, including heterogeneous keys."
  (reify java.util.Comparator
    (compare [_ a b]
      (java.util.Arrays/compareUnsigned (encode-key a) (encode-key b)))))

(defn compat-sort-bytes
  "The bytes a compat file stores sorted key `k` as: UTF-8 for a string and a byte
  array as it is. Nil for any other key, which such a file cannot hold."
  ^bytes [k]
  (cond
    (string? k) (.getBytes ^String k StandardCharsets/UTF_8)
    (bytes? k)  k))

(def compat-key-comparator
  "The ordering of sorted keys in a compat file, where only strings (as raw UTF-8)
  and byte arrays are stored. They compare by `Arrays.compareUnsigned` over their
  bytes, the engine's on-disk order and the same order `key-comparator` gives
  strings. Any other key is never present and sorts before those; two such keys
  keep the order `key-comparator` gives them, so a
  materialized collection whose keys are transformed in memory (say to
  keywords) still holds every entry."
  (reify java.util.Comparator
    (compare [_ a b]
      (let [ba (compat-sort-bytes a)
            bb (compat-sort-bytes b)]
        (cond
          (and ba bb) (java.util.Arrays/compareUnsigned ba bb)
          ba          1
          bb          -1
          :else       (.compare ^java.util.Comparator key-comparator a b))))))

(defn decode-key
  "Decodes a byte array produced by `encode-key` back to the Clojure key."
  [^bytes ba]
  (let [tag (bit-and (int (aget ba 0)) 0xff)]
    (condp = tag
      tag-boolean (= 1 (aget ba 1))
      tag-char    (char (bit-or (bit-shift-left (bit-and (int (aget ba 1)) 0xff) 8)
                                (bit-and (int (aget ba 2)) 0xff)))
      tag-string  (utf8-body ba)
      tag-keyword (decode-keyword ba)
      tag-number  (decode-number ba)
      tag-instant (bytes->instant ba 1)
      tag-date    (bytes->date ba 1)
      tag-uuid    (java.util.UUID. (bytes->long ba 1) (bytes->long ba 9))
      (throw (IllegalArgumentException. (str "Unknown sorted-key tag: " tag))))))
