;; SPDX-License-Identifier: EPL-2.0 OR GPL-2.0-or-later WITH Classpath-exception-2.0
;; Plugs into jepsen-io/redpanda (same license); modelled on its jepsen.redpanda.db.kafka.
(ns jepsen.redpanda.db.vayumq
  "Runs VayuMQ under Jepsen's Redpanda/Kafka test suite. Modelled on jepsen.redpanda.db.kafka.
  The `vayu` binary is uploaded from the control node (/vayu)."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [jepsen [control :as c]
                    [core :as jepsen]
                    [db :as db]]
            [jepsen.control.util :as cu]
            [jepsen.redpanda.db :as redpanda.db]
            [jepsen.redpanda.db.redpanda :as rdb]
            [slingshot.slingshot :refer [try+]]))

(def dir "/opt/vayu")
(def bin (str dir "/vayu"))
(def data (str dir "/data"))
(def log-file (str dir "/vayu.log"))
(def pid-file (str dir "/vayu.pid"))

(defn vayu-id
  "VayuMQ node ids start at 1; Jepsen's start at 0."
  [test node]
  (inc (rdb/node-id test node)))

(defn peers
  [test]
  (->> (:nodes test)
       (map (fn [n] (str (vayu-id test n) "@" n ":9093")))
       (str/join ",")))

(defn signal!
  "Sends a signal to the vayu process, if it runs."
  [sig]
  (try+ (c/su (c/exec :pkill (str "-" sig) :-x "vayu"))
        (catch [:type :jepsen.control/nonzero-exit, :exit 1] _ nil)))

(defrecord DB [node-ids tcpdump]
  db/DB
  (setup! [this test node]
    (rdb/gen-node-id! test node)
    (jepsen/synchronize test)
    (c/su
      (c/exec :mkdir :-p data)
      (c/upload "/vayu" bin)
      (c/exec :chmod "0755" bin))
    (when (:tcpdump test) (db/setup! tcpdump test node))
    (db/start! this test node)
    (Thread/sleep 5000))

  (teardown! [this test node]
    (db/kill! this test node)
    (c/su (c/exec :rm :-rf dir))
    (when (:tcpdump test) (db/teardown! tcpdump test node)))

  db/Process
  (start! [this test node]
    (c/su
      (cu/start-daemon!
        ; VAYU_TEST_COMPACT_BYTES on the control node: compact coordinator logs that often.
        ; VAYU_JEPSEN_SKEW="n2=+300 x1.1;n4=-180 x0.9": those nodes run on a libfaketime clock with
        ; that offset and rate (wall and monotonic), since the containers share the host's clock.
        (let [skew (some-> (System/getenv "VAYU_JEPSEN_SKEW")
                           (->> (re-seq #"([^=;]+)=([^;]+)")
                                (some (fn [[_ n spec]] (when (= n (name node)) spec)))))
              env  (merge (when-let [b (System/getenv "VAYU_TEST_COMPACT_BYTES")]
                            {"VAYU_TEST_COMPACT_BYTES" b})
                          (when skew
                            {"LD_PRELOAD" "/usr/lib/x86_64-linux-gnu/faketime/libfaketimeMT.so.1"
                             "FAKETIME" skew}))]
          (merge {:chdir dir :logfile log-file :pidfile pid-file}
                 (when (seq env) {:env env})))
        bin
        :start
        :--listen "0.0.0.0:9092"
        :--advertised-host node
        :--data-dir data
        :--node-id (vayu-id test node)
        :--peers (peers test)
        :--default-replication-factor (or (:default-topic-replications test) 3))))

  (kill! [this test node]
    (c/su (cu/stop-daemon! bin pid-file)))

  db/Pause
  ; By exact process name: grepkill!'s `pgrep -f | xargs kill` stopped its own xargs once
  ; (vayu already killed by the kill nemesis), which hung the nemesis for hours.
  (pause! [this test node] (signal! "STOP"))
  (resume! [this test node] (signal! "CONT"))

  db/LogFiles
  (log-files [this test node]
    (merge (when (:tcpdump test) (db/log-files tcpdump test node))
           {log-file "vayu.log"}))

  redpanda.db/DB
  (node-id [this test node] (rdb/node-id test node))
  (topic-partition-state [this node topic-partition] :not-implemented))

(defn db []
  (map->DB {:node-ids (atom {})
            :tcpdump  (db/tcpdump {:ports [9092 9093]})}))
