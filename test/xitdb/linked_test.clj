(ns xitdb.linked-test
  "Inserting into, slicing and joining linked lists through `xitdb.linked`."
  (:require
    [clojure.test :refer :all]
    [xitdb.db :as xdb]
    [xitdb.linked :as xlinked]))

(defn- after-swap
  "The value of a new database holding `v` once `f` has changed it."
  [v f]
  (with-open [d (xdb/xit-db :memory)]
    (reset! d v)
    (swap! d f)
    (xdb/materialize @d)))

(deftest insert-anywhere
  (is (= '(:x 1 2 3) (after-swap '(1 2 3) #(xlinked/insert % 0 :x))))
  (is (= '(1 :x 2 3) (after-swap '(1 2 3) #(xlinked/insert % 1 :x))))
  (is (= '(1 2 3 :x) (after-swap '(1 2 3) #(xlinked/insert % 3 :x))) "at the count, it appends")
  (is (= '(:x) (after-swap () #(xlinked/insert % 0 :x))))
  (is (= '(1 {:a [1 #{2}]} nil 2) (after-swap '(1 2) #(-> %
                                                         (xlinked/insert 1 nil)
                                                         (xlinked/insert 1 {:a [1 #{2}]})))))
  (is (= '(1 (2 3) 2 3) (after-swap '(1 2 3) #(xlinked/insert % 1 '(2 3)))) "a list is one element")
  (doseq [i [-1 4]]
    (is (thrown? IllegalArgumentException (after-swap '(1 2 3) #(xlinked/insert % i :x))))))

(deftest slice-range
  (is (= '(2 3) (after-swap '(1 2 3 4) #(xlinked/slice % 1 3))))
  (is (= '(3 4) (after-swap '(1 2 3 4) #(xlinked/slice % 2))))
  (is (= () (after-swap '(1 2) #(xlinked/slice % 2))))
  (is (= () (after-swap '(1 2) #(xlinked/slice % 1 1))))
  (is (= '(1 2) (after-swap '(1 2) #(xlinked/slice % 0 2))))
  (doseq [[start end] [[-1 1] [2 1] [0 4] [4 4]]]
    (is (thrown? IllegalArgumentException (after-swap '(1 2 3) #(xlinked/slice % start end))))))

(deftest join-lists
  (testing "a list of the same database"
    (is (= {:a '(1 2 3 4) :b '(3 4)}
           (after-swap {:a '(1 2) :b '(3 4)} (fn [m] (update m :a xlinked/join (:b m)))))))
  (testing "a list read before the transaction"
    (with-open [d (xdb/xit-db :memory)]
      (reset! d {:a '(1 2)})
      (reset! d {:a '(3)})
      (swap! d update :a xlinked/join (:a (xdb/deref-at d 0)))
      (is (= {:a '(3 1 2)} (xdb/materialize @d)))
      (is (= {:a '(1 2)} (xdb/materialize (xdb/deref-at d 0))))))
  (testing "itself"
    (is (= '(1 2 1 2) (after-swap '(1 2) #(xlinked/join % %))))
    (is (= {:a '(:z 2 1 2)} (after-swap {:a '(1 2)} #(update % :a (fn [l] (assoc (xlinked/join l l) 0 :z)))))))
  (testing "other collections"
    (is (= '(1 2 {:k 3}) (after-swap '(1) #(xlinked/join % [2 {:k 3}]))))
    (is (= '(1 2 3) (after-swap '(1) #(xlinked/join % '(2 3)))))
    (is (= '(1) (after-swap '(1) #(xlinked/join % nil))))
    (is (= {:a '(1 2 [3]) :v [2 [3]]}
           (after-swap {:a '(1) :v [2 [3]]} (fn [m] (update m :a xlinked/join (:v m)))))))
  (testing "empty lists"
    (is (= {:a () :b ()} (after-swap {:a () :b ()} (fn [m] (update m :a xlinked/join (:b m))))))
    (is (= {:a '(1) :b '(1)} (after-swap {:a () :b '(1)} (fn [m] (update m :a xlinked/join (:b m))))))
    (is (= {:a '(1) :b ()} (after-swap {:a '(1) :b ()} (fn [m] (update m :a xlinked/join (:b m)))))))
  (testing "refused values"
    (doseq [other [(map inc [1 2]) #{1} {:a 1} 1 "ab"]]
      (is (thrown? IllegalArgumentException (after-swap '(1) #(xlinked/join % other)))))
    (with-open [d (xdb/xit-db :memory)]
      (reset! d '(1))
      (is (thrown-with-msg? IllegalArgumentException #"different database"
                            (after-swap '(1) #(xlinked/join % @d)))))))

(deftest joined-lists-stay-independent
  (testing "each list keeps its own later changes"
    (is (= {:a '(1 :a 2 3 4 :a) :b '(3 :b 4)}
           (after-swap {:a '(1 2) :b '(3 4)}
                       (fn [m]
                         (-> (update m :a xlinked/join (:b m))
                             (update :b xlinked/insert 1 :b)
                             (update :a xlinked/insert 1 :a)
                             (update :a xlinked/join [:a])))))))
  (testing "also when both were created in this transaction, down to nested values"
    (is (= {:a [[1 :a]] :b [[1 :b]]}
           (after-swap {}
                       (fn [m]
                         (let [m (assoc m :a () :b (list [1]))]
                           (-> (update m :a xlinked/join (:b m))
                               (update-in [:a 0] conj :a)
                               (update-in [:b 0] conj :b)))))))))

(deftest requires-a-list-of-the-transaction
  (with-open [d (xdb/xit-db :memory)]
    (reset! d {:l '(1 2) :v [1 2]})
    (doseq [coll [(:l @d) '(1 2) [1 2] nil]]
      (is (thrown-with-msg? IllegalArgumentException #"inside swap!" (xlinked/insert coll 0 1)))
      (is (thrown-with-msg? IllegalArgumentException #"inside swap!" (xlinked/slice coll 0 1)))
      (is (thrown-with-msg? IllegalArgumentException #"inside swap!" (xlinked/slice coll 0)))
      (is (thrown-with-msg? IllegalArgumentException #"inside swap!" (xlinked/join coll [1]))))
    (is (thrown? IllegalArgumentException (swap! d update :v xlinked/insert 0 1)))
    (is (= {:l '(1 2) :v [1 2]} (xdb/materialize @d)))))

(defn- random-op
  "A step for `matches-a-vector-model`: a function of the linked list and the same
  change to a vector."
  [^java.util.Random rng model]
  (let [n     (count model)
        at    #(.nextInt rng (inc (int %)))
        i     (at n)
        fresh (vec (repeatedly (at 60) #(.nextInt rng)))]
    (case (.nextInt rng 4)
      0 [#(xlinked/insert % i :new) (into (conj (subvec model 0 i) :new) (subvec model i))]
      1 [#(xlinked/join % (apply list fresh)) (into model fresh)]
      2 (if (< n 2000)
          [#(xlinked/join % %) (into model model)]
          [#(xlinked/slice % i) (subvec model i)])
      3 (let [start (at (quot n 4))
              end   (- n (at (quot n 4)))]
          [#(xlinked/slice % start end) (subvec model start end)]))))

(deftest matches-a-vector-model
  (doseq [seed (range 5)]
    (let [rng (java.util.Random. seed)]
      (with-open [d (xdb/xit-db :memory)]
        (reset! d {:l (apply list (range 200))})
        (loop [step 0, model (vec (range 200)), models [model]]
          (if (< step 40)
            ;; several changes in one transaction, some transactions with just one
            (let [[fs model'] (reduce (fn [[fs model] _]
                                        (let [[f model'] (random-op rng model)]
                                          [(conj fs f) model']))
                                      [[] model]
                                      (range (inc (.nextInt rng 3))))]
              (swap! d update :l (fn [l] (reduce (fn [l f] (f l)) l fs)))
              (recur (inc step) model' (conj models model')))
            (doseq [[i expected] (map-indexed vector models)
                    :when (or (zero? (mod i 7)) (= i 40))]
              (is (= expected (vec (:l (xdb/deref-at d i)))) (str "seed " seed ", moment " i)))))))))
