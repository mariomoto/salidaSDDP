package io.github.mariomoto.salidasddp.data

import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.json.JSONArray
import org.json.JSONObject
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Before
import org.junit.Test
import java.net.URLDecoder

class ApiClientTest {
    private val server = MockWebServer()
    private lateinit var client: ApiClient

    @Before
    fun setUp() {
        server.start()
        client = ApiClient(server.url("/").toString(), "secret")
    }

    @After
    fun tearDown() {
        server.shutdown()
    }

    @Test
    fun bareHostGetsHttpAndTheDefaultPort() {
        assertEquals("http://192.168.1.10:8765", normalizeBaseUrl(" 192.168.1.10 "))
        assertEquals("http://pc:9000", normalizeBaseUrl("pc:9000/"))
        assertEquals("https://pc.example.com", normalizeBaseUrl("HTTPS://pc.example.com/"))
        assertThrows(IllegalArgumentException::class.java) { normalizeBaseUrl("ftp://pc") }
        assertThrows(IllegalArgumentException::class.java) { normalizeBaseUrl("  ") }
    }

    @Test
    fun historySendsTheTokenAndKeepsWindowsPaths() {
        respond(200, """{"folders": ["C:\\Estudios\\2029", "D:\\Planificación"]}""")

        assertEquals(listOf("C:\\Estudios\\2029", "D:\\Planificación"), client.history())

        val request = server.takeRequest()
        assertEquals("/api/history", request.path)
        assertEquals("Bearer secret", request.getHeader("Authorization"))
    }

    @Test
    fun browseEncodesThePathAndParsesFoldersAndDrives() {
        val path = "C:\\Estudios\\Planificación 2029"
        respond(
            200,
            JSONObject()
                .put("path", path)
                .put("parent", "C:\\Estudios")
                .put("folders", JSONArray().put(JSONObject().put("name", "Caso A").put("path", "$path\\Caso A")))
                .put("command_files", JSONArray().put("psrio_commands.csv"))
                .toString(),
        )
        respond(200, """{"path": "", "parent": null, "folders": [{"name": "C:\\", "path": "C:\\"}], "command_files": []}""")

        val listing = client.browse(path)
        val drives = client.browse("")

        assertEquals(
            FolderListing(path, "C:\\Estudios", listOf(FolderEntry("Caso A", "$path\\Caso A")), listOf("psrio_commands.csv")),
            listing,
        )
        assertEquals(FolderListing("", null, listOf(FolderEntry("C:\\", "C:\\")), emptyList()), drives)
        val query = server.takeRequest().path!!.substringAfter("?path=")
        assertEquals(path, URLDecoder.decode(query, "UTF-8"))
    }

    @Test
    fun startRunPostsTheFolderAndAConflictCarriesTheActiveRun() {
        respond(201, """{"run": ${runJson("a1", "running")}}""")
        respond(409, """{"error": "A run is already in progress.", "run": ${runJson("a1", "running", listOf("log line"))}}""")

        val run = client.startRun("C:\\jobs", includeSubfolders = true)
        val conflict = assertThrows(RunConflictException::class.java) {
            client.startRun("C:\\other", includeSubfolders = false)
        }

        assertEquals("a1", run.id)
        assertEquals(RunStatus.RUNNING, run.status)
        assertEquals(listOf("log line"), conflict.run.lines)
        val request = server.takeRequest()
        assertEquals("POST", request.method)
        val body = JSONObject(request.body.readUtf8())
        assertEquals("C:\\jobs", body.getString("folder"))
        assertEquals(true, body.getBoolean("include_subfolders"))
    }

    @Test
    fun errorsExposeTheStatusAndServerMessage() {
        server.enqueue(
            MockResponse()
                .setResponseCode(401)
                .setHeader("WWW-Authenticate", "Bearer")
                .setBody("""{"error": "Invalid or missing token."}"""),
        )
        respond(404, """{"error": "Run not found."}""")
        respond(200, """{"run": ${runJson("b2", "failed", listOf("Error: Invalid levels"), "Invalid levels")}}""")

        val error = assertThrows(ApiException::class.java) { client.history() }
        val noRun = client.currentRun()
        val failed = client.run("b2", since = 3)

        assertEquals(401, error.statusCode)
        assertEquals("Invalid or missing token.", error.message)
        assertNull(noRun)
        assertEquals(RunStatus.FAILED, failed.status)
        assertEquals("Invalid levels", failed.error)
        server.takeRequest()
        server.takeRequest()
        assertEquals("/api/runs/b2?since=3", server.takeRequest().path)
    }

    @Test
    fun readmeLoadsTheFileForTheRunAndPropagatesMissingFileErrors() {
        respond(
            200,
            JSONObject()
                .put("filename", "README.txt")
                .put(
                    "readmes",
                    JSONArray().put(
                        JSONObject()
                            .put("folder", "C:\\jobs")
                            .put("contents", "salidaSDDP results\nEnergyOutputs.csv"),
                    ),
                )
                .toString(),
        )
        respond(404, """{"error": "README.txt not found."}""")

        assertEquals(
            listOf(ReadmeDocument("C:\\jobs", "salidaSDDP results\nEnergyOutputs.csv")),
            client.readmes("a1"),
        )
        val request = server.takeRequest()
        assertEquals("/api/runs/a1/readme", request.path)
        assertEquals("Bearer secret", request.getHeader("Authorization"))

        val error = assertThrows(ApiException::class.java) { client.readmes("b2") }
        assertEquals(404, error.statusCode)
        assertEquals("README.txt not found.", error.message)
        assertEquals("/api/runs/b2/readme", server.takeRequest().path)
    }

    private fun respond(code: Int, body: String) {
        server.enqueue(MockResponse().setResponseCode(code).setHeader("Content-Type", "application/json").setBody(body))
    }

    private fun runJson(id: String, status: String, lines: List<String> = emptyList(), error: String? = null) =
        JSONObject()
            .put("id", id)
            .put("folder", "C:\\jobs")
            .put("include_subfolders", true)
            .put("status", status)
            .put("error", error ?: JSONObject.NULL)
            .put("log_path", JSONObject.NULL)
            .put("started_at", "2026-12-10T18:00:00")
            .put("finished_at", JSONObject.NULL)
            .put("lines", JSONArray(lines))
            .put("next", lines.size)
            .toString()
}
