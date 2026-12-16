# Setup

To set up everything, use `docker compose up -d`. To start/stop producer,
consumer or kafka nodes use scripts from ./scripts/.

Grafana is accessible at
http://127.0.0.1:3000/d/kafka-lab/kafka-lab3a-flow-and-failures after setup.

# Experiments

## Experiment 1

![pic-1](./picture-1.png)

I set up the whole cluster and it became fully operational by 09:32, killed one
consumer at 09:33, then second one during the rebalance, at 09:34, as the
result, consumer-4 is now covering partitions 0 and 1 while consumer-3 covers
partition 2. I stopped the producers to verify and got this report:
```
Lord-Ka 2026-11-28T09:35:12.403171+03:00
user=producer-1-user-1 sink=18050 dlt=366 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-10 sink=18050 dlt=364 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-2 sink=18050 dlt=365 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-3 sink=18046 dlt=368 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-4 sink=18067 dlt=347 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-5 sink=17986 dlt=428 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-6 sink=18019 dlt=395 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-7 sink=18064 dlt=350 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-8 sink=18057 dlt=357 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-9 sink=18080 dlt=334 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-1 sink=18022 dlt=397 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-10 sink=18059 dlt=356 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-2 sink=18059 dlt=359 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-3 sink=18054 dlt=364 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-4 sink=18053 dlt=365 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-5 sink=18045 dlt=373 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-6 sink=18029 dlt=389 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-7 sink=18038 dlt=380 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-8 sink=18060 dlt=358 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-9 sink=18063 dlt=353 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-1 sink=18034 dlt=386 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-10 sink=18062 dlt=354 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-2 sink=18074 dlt=345 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-3 sink=18061 dlt=358 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-4 sink=18034 dlt=385 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-5 sink=18027 dlt=392 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-6 sink=18030 dlt=389 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-7 sink=18069 dlt=348 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-8 sink=18076 dlt=341 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-9 sink=18068 dlt=348 missing=0 [none] order_violations=0 repeated_seq=0

duplicates_dropped=59 duplicate_dlt_copies=0
total_users=30 total_gaps=0 total_order_violations=0 total_repeated_seq=0
lag_before=0 lag_after=0 source_changed=False dlt_changed=False
status=PASS
```

You can see the consumer error spike at 09:33, it is caused by the reballance
after two nodes have died. Processing failuers are actually divided into two
spikes, because during reballance consumers don't get any messages, but right
after they get killed, a consumer that replaces the killed one gets a backlog of
messages and it contains a lof of poisoned ones (that are handled in small time
frame and thus failuer spike).

Backlog by partitiuon is spiking for partition-1
(yellow) node, because it got killed first and the rebalance process had to
start over after second consumer killed (blue partition backlog spike). The
third partition got a small spike, because now less consumers had to deal with a
lot of backloged messages and it took some time.

## Experiment 2

![pic-2](./picture-2.png)

At the start of the experiment I killed Kafka-1. Around 09:50 the producer
delivery rate dropped temporarily while Kafka elected new leaders for partitions
previously led by Kafka-1. A surviving broker then became leader for two
partitions. The "Event rate by producer" graph measures confirmed deliveries per
producer, so the drop alone does not show which partition was affected. Each
producer waits for its current message to be acknowledged before sending the
next one, so a delayed write can reduce that producer's entire delivery rate.
The rate recovered after leader election, without a large consumer backlog.

Now I kill Kafka-2 at 9:57. With only one broker/controller left, the three-node
KRaft controller quorum has no majority, so it cannot elect new leaders or make
metadata changes. Separately, the `events` topic requires two in-sync replicas
for acknowledged writes (`min.insync.replicas=2` with `acks=all`). And while the
unprocessed events keep at steady 0, no work is happening, because producers
can't write anything to the queue. As you can see on "event rate by producer"
graph, all producers dropped to 0 delivery rate. Even a partition whose leader
remained on the surviving broker could not acknowledge writes without a second
in-sync replica.

![pic-3](./picture-3.png)

Now I restart all kafka nodes at 10:00. As you can see, the event rate by
producer gets back to normal as well as sink inserts. No excessive backlog
accumulated, so the whole setup looks healthy now. Lets run verify to make sure:

```
Lord-Ka 2026-11-28T10:04:23.151273+03:00
user=producer-1-user-1 sink=18633 dlt=382 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-10 sink=18638 dlt=374 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-2 sink=18637 dlt=377 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-3 sink=18629 dlt=384 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-4 sink=18649 dlt=363 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-5 sink=18577 dlt=435 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-6 sink=18602 dlt=410 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-7 sink=18651 dlt=361 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-8 sink=18637 dlt=375 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-9 sink=18667 dlt=345 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-1 sink=18610 dlt=407 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-10 sink=18645 dlt=367 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-2 sink=18642 dlt=374 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-3 sink=18632 dlt=384 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-4 sink=18634 dlt=382 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-5 sink=18636 dlt=380 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-6 sink=18620 dlt=396 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-7 sink=18627 dlt=389 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-8 sink=18651 dlt=364 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-9 sink=18651 dlt=362 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-1 sink=18624 dlt=395 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-10 sink=18646 dlt=368 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-2 sink=18663 dlt=355 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-3 sink=18651 dlt=366 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-4 sink=18623 dlt=394 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-5 sink=18615 dlt=402 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-6 sink=18612 dlt=405 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-7 sink=18661 dlt=354 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-8 sink=18663 dlt=352 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-9 sink=18653 dlt=361 missing=0 [none] order_violations=0 repeated_seq=0

duplicates_dropped=65 duplicate_dlt_copies=0
total_users=30 total_gaps=0 total_order_violations=0 total_repeated_seq=0
lag_before=0 lag_after=0 source_changed=False dlt_changed=False
status=PASS
```

As you can see, no repeated_seq, order violations or gaps occured.

## Experiment 3

I restarted the producers with KEY_MODE=none, meaning messages are distributed
between partitions randomly, without any regard to user_id (as it was done
before).

The setup looks normal, now lets disable producers to verify:

```
Lord-Ka 2026-11-28T10:12:07.438046+03:00
user=producer-1-user-1 sink=18743 dlt=382 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-10 sink=18744 dlt=377 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-2 sink=18744 dlt=380 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-3 sink=18738 dlt=385 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-4 sink=18758 dlt=364 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-5 sink=18683 dlt=439 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-6 sink=18712 dlt=410 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-7 sink=18759 dlt=363 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-8 sink=18743 dlt=379 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-1-user-9 sink=18776 dlt=345 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-1 sink=18719 dlt=408 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-10 sink=18752 dlt=369 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-2 sink=18751 dlt=375 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-3 sink=18739 dlt=387 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-4 sink=18741 dlt=385 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-5 sink=18741 dlt=385 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-6 sink=18728 dlt=397 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-7 sink=18735 dlt=390 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-8 sink=18756 dlt=368 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-2-user-9 sink=18759 dlt=363 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-1 sink=18731 dlt=398 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-10 sink=18755 dlt=368 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-2 sink=18772 dlt=356 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-3 sink=18760 dlt=367 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-4 sink=18732 dlt=395 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-5 sink=18721 dlt=406 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-6 sink=18716 dlt=411 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-7 sink=18768 dlt=357 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-8 sink=18767 dlt=357 missing=0 [none] order_violations=0 repeated_seq=0
user=producer-3-user-9 sink=18760 dlt=363 missing=0 [none] order_violations=0 repeated_seq=0
duplicates_dropped=65 duplicate_dlt_copies=0
total_users=30 total_gaps=0 total_order_violations=0 total_repeated_seq=0
lag_before=0 lag_after=0 source_changed=False dlt_changed=False
status=PASS
```

As you can see, it passes verification, because producers are just too slow,
they send messages to users in round-robin style and there is enough time for
consumers to process each message before producer has time to insert a new one
to a different partition that may be read out of order.

Now lets speed up the producers and stop consumers for a moment to get some
backlog.

```
Lord-Ka 2026-11-28T10:21:00.969066+03:00
user=producer-1-user-1 sink=19012 dlt=387 missing=0 [none] order_violations=411 repeated_seq=0
user=producer-1-user-10 sink=19013 dlt=381 missing=0 [none] order_violations=427 repeated_seq=0
user=producer-1-user-2 sink=19016 dlt=382 missing=0 [none] order_violations=414 repeated_seq=0
user=producer-1-user-3 sink=19007 dlt=390 missing=0 [none] order_violations=451 repeated_seq=0
user=producer-1-user-4 sink=19028 dlt=368 missing=0 [none] order_violations=391 repeated_seq=0
user=producer-1-user-5 sink=18950 dlt=445 missing=0 [none] order_violations=404 repeated_seq=0
user=producer-1-user-6 sink=18978 dlt=417 missing=0 [none] order_violations=384 repeated_seq=0
user=producer-1-user-7 sink=19025 dlt=370 missing=0 [none] order_violations=398 repeated_seq=0
user=producer-1-user-8 sink=19012 dlt=383 missing=0 [none] order_violations=394 repeated_seq=0
user=producer-1-user-9 sink=19048 dlt=346 missing=0 [none] order_violations=368 repeated_seq=0
user=producer-2-user-1 sink=18990 dlt=412 missing=0 [none] order_violations=392 repeated_seq=0
user=producer-2-user-10 sink=19021 dlt=374 missing=0 [none] order_violations=385 repeated_seq=0
user=producer-2-user-2 sink=19021 dlt=380 missing=0 [none] order_violations=431 repeated_seq=0
user=producer-2-user-3 sink=19009 dlt=392 missing=0 [none] order_violations=403 repeated_seq=0
user=producer-2-user-4 sink=19013 dlt=388 missing=0 [none] order_violations=415 repeated_seq=0
user=producer-2-user-5 sink=19008 dlt=393 missing=0 [none] order_violations=393 repeated_seq=0
user=producer-2-user-6 sink=19002 dlt=398 missing=0 [none] order_violations=332 repeated_seq=0
user=producer-2-user-7 sink=19005 dlt=395 missing=0 [none] order_violations=406 repeated_seq=0
user=producer-2-user-8 sink=19025 dlt=373 missing=0 [none] order_violations=373 repeated_seq=0
user=producer-2-user-9 sink=19028 dlt=368 missing=0 [none] order_violations=374 repeated_seq=0
user=producer-3-user-1 sink=19004 dlt=402 missing=0 [none] order_violations=373 repeated_seq=0
user=producer-3-user-10 sink=19025 dlt=374 missing=0 [none] order_violations=396 repeated_seq=0
user=producer-3-user-2 sink=19046 dlt=359 missing=0 [none] order_violations=385 repeated_seq=0
user=producer-3-user-3 sink=19035 dlt=369 missing=0 [none] order_violations=400 repeated_seq=0
user=producer-3-user-4 sink=18999 dlt=404 missing=0 [none] order_violations=406 repeated_seq=0
user=producer-3-user-5 sink=18990 dlt=413 missing=0 [none] order_violations=381 repeated_seq=0
user=producer-3-user-6 sink=18985 dlt=418 missing=0 [none] order_violations=415 repeated_seq=0
user=producer-3-user-7 sink=19038 dlt=363 missing=0 [none] order_violations=392 repeated_seq=0
user=producer-3-user-8 sink=19038 dlt=362 missing=0 [none] order_violations=402 repeated_seq=0
user=producer-3-user-9 sink=19030 dlt=369 missing=0 [none] order_violations=397 repeated_seq=0

duplicates_dropped=65 duplicate_dlt_copies=0
total_users=30 total_gaps=0 total_order_violations=11893 total_repeated_seq=0
lag_before=0 lag_after=0 source_changed=False dlt_changed=False
status=FAIL
```

New we see a lot of order violations, because backlog is already filled up and
messages for each user are randomly distributed between partitions. E.g. at some
point, there is message order for producer-1-user-1 1 on partition 0, 2 on
partition 1 and 3 on partition 2. Now it has to be a miracle for the consumers
to process those messages in orderly fashion, because they get a to pull at
random time and partition 2 can be handled before 1 or 0 with ease.
