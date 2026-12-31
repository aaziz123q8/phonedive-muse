package app.phonedive

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Test

class MetaPlannerTest {
    @Test fun museNeverGetsTheRefusedNoneLevel() {
        assertEquals("minimal", MetaMuse.effort(thinking = false, minimalRefused = false))
        assertEquals("low", MetaMuse.effort(thinking = false, minimalRefused = true))
        assertEquals("medium", MetaMuse.effort(thinking = true, minimalRefused = true))
    }

    @Test fun bodyHoldsTheScreenPicture() {
        val body = MetaMuse.body(Turn("t", "sys", "open Settings", "QUJD"), MetaMuse.SPARK, "minimal")
        val content = body.getJSONArray("messages").getJSONObject(1).getJSONArray("content")
        assertEquals("open Settings", content.getJSONObject(0).getString("text"))
        assertEquals("data:image/jpeg;base64,QUJD", content.getJSONObject(1).getJSONObject("image_url").getString("url"))
        assertFalse(body.has("temperature"))
    }
}
