(ns xitdb.util.raw-bytes
  "Byte strings that are not Clojure text: binary data, and bytes whose format
  tag belongs to another application."
  (:import
    [java.nio ByteBuffer]
    [java.nio.charset CharacterCodingException StandardCharsets]
    [java.util Arrays]))

(defn utf8-string
  "Decodes `ba` as UTF-8, or returns nil when it is not valid UTF-8.
  Decoding turns malformed input into U+FFFD, so only text containing that
  character needs the slower strict check; it may also have been stored as is."
  ^String [^bytes ba]
  (let [text (String. ba StandardCharsets/UTF_8)]
    (if (neg? (.indexOf text 0xFFFD))
      text
      (try
        (str (.decode (.newDecoder StandardCharsets/UTF_8) (ByteBuffer/wrap ba)))
        (catch CharacterCodingException _ nil)))))

(defn string-or-bytes
  "`ba` as a string when it is valid UTF-8, otherwise `ba` itself."
  [^bytes ba]
  (or (utf8-string ba) ba))

;; Bytes stored with a two-byte format tag that xitdb-clj gives no meaning to.
;; `tag` is a two-character string and `bytes` the untouched value.
(deftype TaggedBytes [^String tag ^bytes bytes]
  clojure.lang.ILookup
  (valAt [this k]
    (.valAt this k nil))

  (valAt [_ k not-found]
    (case k
      :tag tag
      :bytes bytes
      not-found))

  clojure.lang.IHashEq
  (hasheq [this]
    (.hashCode this))

  Object
  (equals [_ other]
    (and (instance? TaggedBytes other)
         (= tag (.-tag ^TaggedBytes other))
         (Arrays/equals bytes ^bytes (.-bytes ^TaggedBytes other))))

  (hashCode [_]
    (unchecked-add-int (unchecked-multiply-int 31 (.hashCode tag))
                       (Arrays/hashCode bytes)))

  (toString [_]
    (String. bytes StandardCharsets/UTF_8)))

(defmethod print-method TaggedBytes [^TaggedBytes o ^java.io.Writer w]
  (.write w "#TaggedBytes[")
  (print-method (.-tag o) w)
  (.write w " ")
  (if-let [text (utf8-string (.-bytes o))]
    (print-method text w)
    (.write w (str (alength ^bytes (.-bytes o)) " bytes")))
  (.write w "]"))

(defn tagged-bytes
  "A TaggedBytes with format tag `tag`, a string of two single-byte characters,
  and value `v`, a string (stored as UTF-8) or a byte array."
  ^TaggedBytes [tag v]
  (when-not (and (string? tag) (= 2 (count tag)) (every? #(< (int %) 256) tag))
    (throw (IllegalArgumentException.
             (str "A format tag is a string of exactly two bytes, got: " (pr-str tag)))))
  (cond
    (string? v) (TaggedBytes. tag (.getBytes ^String v StandardCharsets/UTF_8))
    (bytes? v)  (TaggedBytes. tag v)
    :else       (throw (IllegalArgumentException.
                         (str "Tagged bytes hold a string or a byte array, got: " (type v))))))

;; ISO-8859-1 maps each byte to one character and back, so no tag is ever altered.

(defn tag->bytes ^bytes [^String tag]
  (.getBytes tag StandardCharsets/ISO_8859_1))

(defn bytes->tag ^String [^bytes ba]
  (String. ba StandardCharsets/ISO_8859_1))
