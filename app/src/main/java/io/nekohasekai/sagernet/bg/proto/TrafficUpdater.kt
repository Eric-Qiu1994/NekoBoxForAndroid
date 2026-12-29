package io.nekohasekai.sagernet.bg.proto

import android.os.SystemClock

class TrafficUpdater(
    private val box: libcore.BoxInstance,
    val items: List<TrafficLooperData>, // contain "bypass"
) {

    class TrafficLooperData(
        // Don't associate proxyEntity
        var tag: String,
        var tx: Long = 0,
        var rx: Long = 0,
        var txBase: Long = 0,
        var rxBase: Long = 0,
        var txRate: Long = 0,
        var rxRate: Long = 0,
        var lastUpdate: Long = 0,
        var ignore: Boolean = false,
    )

    fun updateOne(item: TrafficLooperData): TrafficLooperData {
        // query stats first so bytes are never lost even on the initial sample
        val tx = box.queryStats(item.tag, "uplink")
        val rx = box.queryStats(item.tag, "downlink")

        val now = SystemClock.elapsedRealtime()
        val prev = item.lastUpdate
        item.lastUpdate = now
        val interval = now - prev

        item.rx += rx
        item.tx += tx
        if (prev == 0L || interval <= 0L) {
            item.rxRate = 0L
            item.txRate = 0L
        } else {
            item.rxRate = rx * 1000 / interval
            item.txRate = tx * 1000 / interval
        }

        // return diff
        return TrafficLooperData(
            tag = item.tag,
            rx = rx,
            tx = tx,
            rxRate = item.rxRate,
            txRate = item.txRate,
        )
    }

    suspend fun updateAll() {
        val updated = mutableMapOf<String, TrafficLooperData>() // diffs
        items.forEach { item ->
            if (item.ignore) {
                item.rxRate = 0L
                item.txRate = 0L
                return@forEach
            }
            var diff = updated[item.tag]
            // query a tag only once
            if (diff == null) {
                diff = updateOne(item)
                updated[item.tag] = diff
            } else {
                item.rx += diff.rx
                item.tx += diff.tx
                item.rxRate = diff.rxRate
                item.txRate = diff.txRate
            }
        }
    }
}
