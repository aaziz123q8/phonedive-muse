package app.phonedive

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import kotlin.coroutines.coroutineContext

/** The Meta models and the request that this app sends to them. */
object MetaMuse {
    const val BASE_URL = "https://api.meta.ai/v1"
    const val KEYS_URL = "https://dev.meta.ai/"
    const val SPARK = "muse-spark-1.3"
    const val WONDER = "muse-wonder-1.0"
    val models = listOf(SPARK, WONDER)

    /** Muse always reasons ("none" is refused), so a normal step uses the lightest level. */
    fun effort(thinking: Boolean, minimalRefused: Boolean): String =
        if (thinking) "medium" else if (minimalRefused) "low" else "minimal"

    fun body(turn: Turn, model: String, effort: String): JSONObject {
        val content: Any = if (turn.image == null) turn.text else JSONArray()
            .put(JSONObject().put("type", "text").put("text", turn.text))
            .put(JSONObject().put("type", "image_url")
                .put("image_url", JSONObject().put("url", "data:image/jpeg;base64,${turn.image}")))
        return JSONObject()
            .put("model", model)
            .put("stream", true)
            .put("reasoning_effort", effort)
            // Reasoning counts against this limit, so a small one can cut the commands off.
            .put("max_completion_tokens", if (turn.thinking) 8000 else 3000)
            .put("messages", JSONArray()
                .put(JSONObject().put("role", "system").put("content", turn.system))
                .put(JSONObject().put("role", "user").put("content", content)))
    }
}

/** Meta Muse planner: Meta Model API, Chat Completions with SSE streaming. */
class MetaPlanner(
    private val key: String,
    private val model: String,
    private val base: String = MetaMuse.BASE_URL,
) : Planner {
    override val name = "meta:$model"

    override suspend fun stream(turn: Turn, onText: (String) -> Unit) {
        try {
            streamOnce(turn, MetaMuse.effort(turn.thinking, model in noMinimal), onText)
        } catch (e: PlannerError) {
            val msg = e.message.orEmpty()
            // A refused request has sent no text, so it is safe to ask again.
            if (turn.thinking || model in noMinimal || "HTTP 400" !in msg ||
                !("reasoning" in msg || "effort" in msg || "minimal" in msg)) throw e
            noMinimal.add(model)
            streamOnce(turn, MetaMuse.effort(thinking = false, minimalRefused = true), onText)
        }
    }

    private suspend fun streamOnce(turn: Turn, effort: String, onText: (String) -> Unit) = withContext(Dispatchers.IO) {
        val call = Http.cloud.newCall(Request.Builder()
            .url("$base/chat/completions")
            .header("Authorization", "Bearer $key")
            .header("Accept", "text/event-stream")
            .post(MetaMuse.body(turn, model, effort).toString().toRequestBody(JSON))
            .build())
        // Closes the connection at once when the user stops the task, also during a blocked read.
        val stop = launch(start = CoroutineStart.UNDISPATCHED) {
            try { awaitCancellation() } finally { call.cancel() }
        }
        try {
            call.execute().use { res ->
                if (!res.isSuccessful) {
                    throw PlannerError("Meta Muse HTTP ${res.code} ${res.body?.string()?.take(300).orEmpty()}".trim())
                }
                val reader = res.body?.charStream()?.buffered() ?: throw PlannerError("Meta Muse sent an empty answer")
                var cutOff = false
                var emitted = false
                while (true) {
                    coroutineContext.ensureActive()
                    val line = reader.readLine() ?: break
                    if (!line.startsWith("data:")) continue
                    val data = line.substring(5).trim()
                    if (data == "[DONE]") break
                    val event = runCatching { JSONObject(data) }.getOrNull() ?: continue
                    event.optJSONObject("error")?.let {
                        throw PlannerError("Meta Muse: ${it.optStringOrNull("message") ?: "error"}")
                    }
                    if (event.optJSONArray("choices")?.optJSONObject(0)?.optStringOrNull("finish_reason") == "length") cutOff = true
                    val text = extractChatDeltaContent(data)
                    if (!text.isNullOrEmpty()) { emitted = true; onText(text) }
                }
                if (cutOff && !emitted) throw PlannerError("Meta Muse used its whole answer limit for reasoning")
            }
        } catch (e: java.io.IOException) {
            coroutineContext.ensureActive() // A stopped task closes the connection. That is not an error.
            throw e
        } finally {
            stop.cancel()
        }
    }

    private companion object {
        val JSON = "application/json; charset=utf-8".toMediaType()
        val noMinimal: MutableSet<String> = java.util.Collections.synchronizedSet(HashSet())
    }
}
