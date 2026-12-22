(ns xitdb.foreign-values-test
  "Values other languages write that Clojure has no literal for: unsigned
  integers, binary data and bytes with a format tag of their own. What Clojure
  stores is checked through the xitdb-java API, in both modes."
  (:require
    [clojure.test :refer :all]
    [xitdb.db :as xdb])
  (:import
    [io.github.radarroark.xitdb
     Database Database$Bytes Database$ContextFunction Database$Int Database$Uint
     ReadArrayList ReadCursor ReadHashMap ReadHashSet ReadLinkedArrayList ReadSortedMap Slot
     Tag WriteArrayList WriteHashMap WriteHashSet WriteLinkedArrayList WriteSortedMap]
    [java.util Arrays]
    [xitdb.db XITDBDatabase]))

(def ^:private modes [:clojure :compat])

(defn- bytes-of ^bytes [& xs]
  (byte-array (map unchecked-byte xs)))

(def ^:private binary [0xff 0x00 0xfe 0x80])

(defn- java-write!
  "Appends a moment to compat `d` by passing a WriteHashMap at its root to `f`, as
  a plain Java app would."
  [^XITDBDatabase d f]
  (let [hist (WriteArrayList. (.rootCursor ^Database (.-rwdb d)))]
    (.appendContext hist (.getSlot hist -1)
                    (reify Database$ContextFunction
                      (run [_ cursor] (f (WriteHashMap. cursor)) nil)))))

(defn- cursor-at
  "The Java read cursor under string key `k` of the latest moment of compat `d`."
  ^ReadCursor [^XITDBDatabase d ^String k]
  (let [hist (ReadArrayList. (.rootCursor ^Database (.-rodb d)))]
    (.getCursor (ReadHashMap. (.getCursor hist -1)) k)))

(defn- tag-of [^ReadCursor cursor]
  (.tag (.slot cursor)))

(defn- format-tag [^ReadCursor cursor]
  (some-> (.formatTag (.readBytesObject cursor nil)) (String. "ISO-8859-1")))

(defmacro ^:private with-compat
  "Binds `d` to a compat database to which Java code `init` has written the map
  bound to `m`."
  [[d m & init] & body]
  `(with-open [~d (xdb/xit-db :memory {:mode :compat})]
     (java-write! ~d (fn [~(with-meta m {:tag 'io.github.radarroark.xitdb.WriteHashMap})] ~@init))
     ~@body))

;; ---------------------------------------------------------------------------
;; Unsigned integers

(deftest replacing-an-unsigned-integer-keeps-it-unsigned
  (testing "in a hash map"
    (with-compat [d m (.put m "age" (Database$Uint. 42))]
      (swap! d update "age" inc)
      (is (= 43 (get @d "age")))
      (is (= 43 (.readUint (cursor-at d "age"))))
      (swap! d assoc "age" 0)
      (is (= 0 (.readUint (cursor-at d "age"))))))
  (testing "through a cursor and a keypath"
    (with-compat [d m
                  (.put (WriteHashMap. (.putCursor m "person")) "age" (Database$Uint. 42))]
      (swap! (xdb/xdb-cursor d ["person" "age"]) inc)
      (is (= 43 (.readUint (.getCursor (ReadHashMap. (cursor-at d "person")) "age"))))
      (reset! (xdb/xdb-cursor d ["person" "age"]) 7)
      (is (= 7 (.readUint (.getCursor (ReadHashMap. (cursor-at d "person")) "age"))))
      (swap! d update-in ["person" "age"] + 3)
      (is (= 10 (.readUint (.getCursor (ReadHashMap. (cursor-at d "person")) "age"))))))
  (testing "in a sorted map, an array list and a linked list"
    (with-compat [d m
                  (.put (WriteSortedMap. (.putCursor m "scores")) "bob" (Database$Uint. 1))
                  (.append (WriteArrayList. (.putCursor m "array")) (Database$Uint. 1))
                  (.append (WriteLinkedArrayList. (.putCursor m "linked")) (Database$Uint. 1))]
      (swap! d (fn [m] (-> m
                           (update-in ["scores" "bob"] inc)
                           (update-in ["array" 0] inc)
                           (update-in ["linked" 0] inc))))
      (is (= 2 (.readUint (.getCursor (ReadSortedMap. (cursor-at d "scores")) "bob"))))
      (is (= 2 (.readUint (.getCursor (ReadArrayList. (cursor-at d "array")) 0))))
      (is (= 2 (.readUint (.getCursor (ReadLinkedArrayList. (cursor-at d "linked")) 0))))))
  (testing "until the value no longer fits"
    (with-compat [d m (.put m "n" (Database$Uint. 1))]
      (swap! d update "n" - 5)
      (is (= -4 (.readInt (cursor-at d "n"))))
      (swap! d assoc "n" "text")
      (is (= "text" (get @d "n"))))))

(deftest other-integers-stay-signed
  (with-compat [d m
                (.put m "signed" (Database$Int. 1))
                (.put m "unsigned" (Database$Uint. 1))
                (.append (WriteArrayList. (.putCursor m "array")) (Database$Uint. 1))]
    (swap! d (fn [m] (-> m
                         (update "signed" inc)
                         (assoc "new" 5)
                         (update "array" conj 2))))
    (is (= 2 (.readInt (cursor-at d "signed"))))
    (is (= 5 (.readInt (cursor-at d "new"))))
    (is (= 2 (.readInt (.getCursor (ReadArrayList. (cursor-at d "array")) 1))))
    (testing "an integer written after the unsigned one was removed is new"
      (swap! d dissoc "unsigned")
      (swap! d assoc "unsigned" 3)
      (is (= 3 (.readInt (cursor-at d "unsigned")))))))

(def ^:private two-63 9223372036854775808N)
(def ^:private two-64-1 18446744073709551615N)

(deftest reads-large-unsigned-integers
  (with-compat [d m
                (.put m "2^63" (Slot. Long/MIN_VALUE Tag/UINT))
                (.put m "2^64-1" (Slot. -1 Tag/UINT))
                (.put m "2^63-1" (Database$Uint. Long/MAX_VALUE))]
    (is (= {"2^63" two-63, "2^64-1" two-64-1, "2^63-1" Long/MAX_VALUE} (xdb/materialize @d)))
    (is (instance? clojure.lang.BigInt (get @d "2^63")))
    (is (instance? Long (get @d "2^63-1")))
    (swap! d update "2^63" inc)
    (is (= 9223372036854775809N (get @d "2^63")))
    (testing "an unsigned value that shrinks below 2^63 stays unsigned"
      (swap! d update "2^63" - 2)
      (is (= Long/MAX_VALUE (.readUint (cursor-at d "2^63")))))))

(deftest writes-large-integers
  (doseq [mode modes]
    (testing mode
      (with-open [d (xdb/xit-db :memory {:mode mode})]
        (let [v {"list"   (list two-63)
                 "vec"    [two-63 two-64-1 (biginteger two-63) 5N -5N]
                 "map"    {"k" two-64-1}
                 "sorted" (sorted-map "k" two-64-1)
                 "min"    (bigint Long/MIN_VALUE)}]
          (reset! d v)
          (is (= v (xdb/materialize @d))))
        (swap! d assoc "n" two-63)
        (is (= two-63 (get @d "n")))
        (when (= :compat mode)
          (is (= Tag/UINT (tag-of (cursor-at d "n"))))
          (is (= Long/MIN_VALUE (.value (.slot (cursor-at d "n")))))
          (is (= Tag/INT (tag-of (cursor-at d "min")))))
        (doseq [n [(inc two-64-1) (dec' Long/MIN_VALUE)]]
          (is (thrown-with-msg? IllegalArgumentException #"out of range" (swap! d assoc "n" n)))
          (is (thrown-with-msg? IllegalArgumentException #"out of range" (swap! d assoc "v" [n]))))
        (is (= two-63 (get @d "n"))))))
  (testing "as map keys and set members in Clojure mode"
    (with-open [d (xdb/xit-db :memory)]
      (reset! d {two-63 :big, :set #{two-64-1 1}})
      (is (= :big (get @d two-63)))
      (is (nil? (get @d Long/MIN_VALUE)))
      (is (contains? (:set @d) two-64-1))
      (is (= {two-63 :big, :set #{two-64-1 1}} (xdb/materialize @d))))))

;; ---------------------------------------------------------------------------
;; Binary data

(deftest reads-binary-data-as-byte-arrays
  (with-compat [d m
                (.put m "short" (Database$Bytes. (bytes-of 0xff 0xfe)))
                (.put m "long" (Database$Bytes. (byte-array 1000 (unchecked-byte 0x80))))
                (.put m "text" (Database$Bytes. "text"))
                (.put m "replacement" (Database$Bytes. "a\ufffdb"))]
    (is (Arrays/equals (bytes-of 0xff 0xfe) ^bytes (get @d "short")))
    (is (Arrays/equals (byte-array 1000 (unchecked-byte 0x80)) ^bytes (get @d "long")))
    (is (= "text" (get @d "text")))
    (is (= "a\ufffdb" (get @d "replacement"))
        "U+FFFD itself is valid text, not a sign of malformed bytes")
    (testing "copying it changes neither the bytes nor the lack of a tag"
      (swap! d (fn [m] (assoc m "copy" (get m "short"))))
      (is (Arrays/equals (bytes-of 0xff 0xfe) (.readBytes (cursor-at d "copy") nil)))
      (is (nil? (format-tag (cursor-at d "copy")))))))

(deftest byte-arrays-round-trip
  (doseq [mode modes
          [label ba] {"binary"             (apply bytes-of binary)
                      "empty"              (byte-array 0)
                      "short text"         (.getBytes "hi")
                      "text"               (.getBytes "héllo, this is long enough" "UTF-8")
                      "zeros"              (byte-array 5)
                      "binary, long"       (byte-array 5000 (unchecked-byte 0xff))}]
    (testing (str mode " " label)
      (with-open [d (xdb/xit-db :memory {:mode mode})]
        (reset! d {"map" ba, "vec" [ba], "list" (list ba), "sorted" (sorted-map "k" ba)})
        (swap! d assoc "assoc" ba)
        (doseq [path [["map"] ["vec" 0] ["list" 0] ["sorted" "k"] ["assoc"]]
                :let [stored (get-in @d path)]]
          (is (bytes? stored) (str path))
          (is (Arrays/equals ^bytes ba ^bytes stored) (str path)))
        (when (= :compat mode)
          (is (Arrays/equals ^bytes ba (.readBytes (cursor-at d "map") nil))))))))

(deftest byte-arrays-are-tagged-only-when-they-could-be-text
  (with-open [d (xdb/xit-db :memory {:mode :compat})]
    (reset! d {"binary" (apply bytes-of binary), "text" (.getBytes "hi")})
    (is (nil? (format-tag (cursor-at d "binary"))))
    (is (= "by" (format-tag (cursor-at d "text"))))))

(deftest binary-keys-in-compat-files
  (let [k (apply bytes-of binary)]
    (with-compat [d m
                  (.put (WriteHashMap. (.putCursor m "map")) (Database$Bytes. k) (Database$Bytes. "v"))
                  (.put (WriteHashSet. (.putCursor m "set")) (Database$Bytes. k))
                  (.put (WriteSortedMap. (.putCursor m "sorted")) k (Database$Bytes. "v"))
                  (.put (WriteSortedMap. (.putCursor m "sorted")) "text" (Database$Bytes. "w"))]
      (testing "a key read from a collection finds its own entry"
        (is (= "v" (get (get @d "map") (first (keys (get @d "map"))))))
        (is (contains? (get @d "set") (first (get @d "set"))))
        (is (= ["w" "v"] (map #(get (get @d "sorted") %) (keys (get @d "sorted"))))))
      (testing "and so does any equal array"
        (is (= "v" (get-in @d ["map" (aclone k)])))
        (is (= "v" (get-in @d ["sorted" (aclone k)]))))
      (testing "a materialized sorted map still finds it"
        (is (= "v" (get (get (xdb/materialize @d) "sorted") (aclone k)))))
      (testing "Java finds what Clojure wrote"
        (swap! d (fn [m] (-> m
                             (assoc-in ["map" (bytes-of 0xc0)] 1)
                             (update "set" conj (bytes-of 0xc0))
                             (update "set" disj k)
                             (assoc-in ["sorted" (bytes-of 0xc0)] 1))))
        (is (= 1 (.readInt (.getCursor (ReadHashMap. (cursor-at d "map")) (Database$Bytes. (bytes-of 0xc0))))))
        (is (some? (.getCursor (ReadHashSet. (cursor-at d "set")) (Database$Bytes. (bytes-of 0xc0)))))
        (is (nil? (.getCursor (ReadHashSet. (cursor-at d "set")) (Database$Bytes. k))))
        (is (= 1 (.readInt (.getCursor (ReadSortedMap. (cursor-at d "sorted")) (bytes-of 0xc0)))))))))

(deftest binary-keys-are-refused-in-clojure-mode
  (with-open [d (xdb/xit-db :memory)]
    (doseq [k [(byte-array 1) (xdb/tagged-bytes "zz" "k") [(byte-array 1)]]]
      (is (thrown? IllegalArgumentException (reset! d {k 1})))
      (is (thrown? IllegalArgumentException (reset! d #{k}))))
    (is (thrown? IllegalArgumentException (reset! d (sorted-map-by (constantly 0) (byte-array 1) 1))))))

;; ---------------------------------------------------------------------------
;; Format tags of other applications

(deftest unknown-format-tags-survive
  (with-compat [d m
                (.put m "short" (Database$Bytes. "ab" "zz"))
                (.put m "long" (Database$Bytes. "# a longer document" "md"))
                (.put m "binary" (Database$Bytes. (apply bytes-of binary) (bytes-of 0xff 0x01)))]
    (let [v (get @d "long")]
      (is (= "md" (:tag v)))
      (is (Arrays/equals (.getBytes "# a longer document") ^bytes (:bytes v)))
      (is (= "# a longer document" (str v)))
      (is (nil? (:other v)))
      (is (= ::none (get v :other ::none)))
      (is (= "#TaggedBytes[\"md\" \"# a longer document\"]" (pr-str v))))
    (is (= "#TaggedBytes[\"\u00ff\u0001\" 4 bytes]" (pr-str (get @d "binary"))))
    (testing "copying, moving into other collections and materializing keep the tag"
      (swap! d (fn [m] (-> m
                           (assoc "copy" (get m "long"))
                           (assoc "vec" [(get m "short") (get m "binary")]))))
      (is (= "md" (format-tag (cursor-at d "copy"))))
      (is (= "# a longer document" (String. (.readBytes (cursor-at d "copy") nil))))
      (let [array (ReadArrayList. (cursor-at d "vec"))]
        (is (= "zz" (format-tag (.getCursor array 0))))
        (is (= "\u00ff\u0001" (format-tag (.getCursor array 1)))
            "a tag that isn't text is kept byte for byte"))
      (let [v (xdb/materialize @d)]
        (reset! d v)
        (is (= v (xdb/materialize @d)))
        (is (= "md" (format-tag (cursor-at d "long"))))))))

(deftest writes-tagged-bytes
  (doseq [mode modes]
    (testing mode
      (with-open [d (xdb/xit-db :memory {:mode mode})]
        (let [v {"text" (xdb/tagged-bytes "js" "let x"), "vec" [(xdb/tagged-bytes "zz" (byte-array 3))]}]
          (reset! d v)
          (is (= v (xdb/materialize @d)))))))
  (testing "values compare by tag and bytes"
    (let [a (xdb/tagged-bytes "js" "x")]
      (is (= a (xdb/tagged-bytes "js" (.getBytes "x"))))
      (is (= (hash a) (hash (xdb/tagged-bytes "js" "x"))))
      (is (= #{a} (set [a (xdb/tagged-bytes "js" "x")])))
      (is (not= a (xdb/tagged-bytes "ts" "x")))
      (is (not= a (xdb/tagged-bytes "js" "y")))
      (is (not= a "x"))))
  (testing "a tag is exactly two bytes"
    (doseq [tag ["" "x" "xyz" "é漢" nil :js]]
      (is (thrown-with-msg? IllegalArgumentException #"exactly two bytes" (xdb/tagged-bytes tag "x")))))
  (is (thrown? IllegalArgumentException (xdb/tagged-bytes "js" 1))))

(deftest tagged-keys-in-compat-files
  (with-compat [d m
                (.put (WriteHashMap. (.putCursor m "map")) (Database$Bytes. "k" "zz") (Database$Bytes. "v"))]
    (let [m (get @d "map")]
      (is (= [(xdb/tagged-bytes "zz" "k")] (keys m)))
      (is (= "v" (get m (first (keys m)))) "a key read from the map finds its entry")
      (is (= "v" (get m "k")) "other languages hash a key's bytes without its tag"))
    (swap! d update "map" (fn [m] (assoc m (first (keys m)) "w")))
    (is (= {(xdb/tagged-bytes "zz" "k") "w"} (xdb/materialize (get @d "map"))))))
