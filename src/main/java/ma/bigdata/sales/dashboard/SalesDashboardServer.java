package ma.bigdata.sales.dashboard;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

public class SalesDashboardServer {
    private static final int DEFAULT_PORT = 9090;
    private static final String DEFAULT_SPARK_OUTPUT_PATH = "streaming/output/sales-by-city";
    private static final String DEFAULT_MAP_REDUCE_OUTPUT_PATH = "data";

    private static final List<MapReduceFile> MAP_REDUCE_FILES = Arrays.asList(
            new MapReduceFile("Chiffre d'affaires par ville", "output_v1_chiffre_affaires_par_ville.txt", "ca"),
            new MapReduceFile("Chiffre d'affaires par produit", "output_v2_chiffre_affaires_par_produit.txt", "ca"),
            new MapReduceFile("Quantite par ville", "output_v3_quantite_par_ville.txt", "quantite"),
            new MapReduceFile("Quantite par produit", "output_v4_quantite_par_produit.txt", "quantite"),
            new MapReduceFile("Chiffre d'affaires par ville et produit", "output_v5_chiffre_affaires_par_ville_et_produit.txt", "ca")
    );

    public static void main(String[] args) throws IOException {
        int requestedPort = args.length >= 1 ? Integer.parseInt(args[0]) : DEFAULT_PORT;
        Path sparkOutputPath = Paths.get(args.length >= 2 ? args[1] : DEFAULT_SPARK_OUTPUT_PATH).toAbsolutePath().normalize();
        Path mapReduceOutputPath = Paths.get(args.length >= 3 ? args[2] : DEFAULT_MAP_REDUCE_OUTPUT_PATH).toAbsolutePath().normalize();

        ServerBinding binding = createServer(requestedPort);
        HttpServer server = binding.server;
        server.createContext("/", new PageHandler());
        server.createContext("/api/dashboard", new DashboardHandler(sparkOutputPath, mapReduceOutputPath));
        server.createContext("/api/results", new SparkResultsHandler(sparkOutputPath));
        server.setExecutor(null);
        server.start();

        if (binding.port != requestedPort) {
            System.out.println("Port " + requestedPort + " deja utilise, utilisation du port " + binding.port);
        }
        System.out.println("Dashboard demarre : http://localhost:" + binding.port);
        System.out.println("Resultats Spark : " + sparkOutputPath);
        System.out.println("Resultats MapReduce : " + mapReduceOutputPath);
    }

    private static ServerBinding createServer(int requestedPort) throws IOException {
        IOException lastError = null;
        for (int port = requestedPort; port < requestedPort + 20; port++) {
            try {
                return new ServerBinding(HttpServer.create(new InetSocketAddress(port), 0), port);
            } catch (BindException e) {
                lastError = e;
            }
        }
        throw lastError == null ? new IOException("Aucun port disponible") : lastError;
    }

    private static class PageHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                send(exchange, 405, "text/plain; charset=utf-8", "Method not allowed");
                return;
            }

            send(exchange, 200, "text/html; charset=utf-8", page());
        }
    }

    private static class DashboardHandler implements HttpHandler {
        private final Path sparkOutputPath;
        private final Path mapReduceOutputPath;

        DashboardHandler(Path sparkOutputPath, Path mapReduceOutputPath) {
            this.sparkOutputPath = sparkOutputPath;
            this.mapReduceOutputPath = mapReduceOutputPath;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                send(exchange, 405, "application/json; charset=utf-8", "{\"error\":\"Method not allowed\"}");
                return;
            }

            String json = "{"
                    + "\"nodes\":" + nodesJson() + ","
                    + "\"mapReduce\":" + mapReduceJson(mapReduceOutputPath) + ","
                    + "\"spark\":" + sparkJson(sparkOutputPath)
                    + "}";
            send(exchange, 200, "application/json; charset=utf-8", json);
        }
    }

    private static class SparkResultsHandler implements HttpHandler {
        private final Path sparkOutputPath;

        SparkResultsHandler(Path sparkOutputPath) {
            this.sparkOutputPath = sparkOutputPath;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                send(exchange, 405, "application/json; charset=utf-8", "{\"error\":\"Method not allowed\"}");
                return;
            }

            send(exchange, 200, "application/json; charset=utf-8", sparkJson(sparkOutputPath));
        }
    }

    private static String nodesJson() {
        List<NodeStatus> nodes = readDockerNodes();
        int running = 0;
        for (NodeStatus node : nodes) {
            if (node.running) {
                running++;
            }
        }

        StringBuilder json = new StringBuilder();
        json.append("{\"running\":").append(running)
                .append(",\"total\":").append(nodes.size())
                .append(",\"items\":[");
        for (int i = 0; i < nodes.size(); i++) {
            NodeStatus node = nodes.get(i);
            if (i > 0) {
                json.append(',');
            }
            json.append("{\"name\":\"").append(escape(node.name))
                    .append("\",\"status\":\"").append(escape(node.status))
                    .append("\",\"ports\":\"").append(escape(node.ports))
                    .append("\",\"role\":\"").append(escape(node.role))
                    .append("\",\"running\":").append(node.running)
                    .append('}');
        }
        json.append("]}");
        return json.toString();
    }

    private static List<NodeStatus> readDockerNodes() {
        List<NodeStatus> nodes = readDockerNodesWithCommand("docker");
        if (nodes.isEmpty()) {
            nodes = readDockerNodesWithCommand("C:\\Program Files\\Docker\\Docker\\resources\\bin\\docker.exe");
        }
        if (nodes.isEmpty()) {
            nodes = expectedNodes();
        }

        nodes.sort(Comparator.comparing((NodeStatus node) -> node.role).thenComparing(node -> node.name));
        return nodes;
    }

    private static List<NodeStatus> readDockerNodesWithCommand(String dockerCommand) {
        List<NodeStatus> nodes = new ArrayList<>();
        Process process = null;

        try {
            ProcessBuilder builder = new ProcessBuilder(
                    dockerCommand, "ps", "--format", "{{.Names}}|{{.Status}}|{{.Ports}}"
            );
            builder.redirectErrorStream(true);
            process = builder.start();

            try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split("\\|", -1);
                    if (parts.length >= 2) {
                        String name = parts[0].trim();
                        String status = parts[1].trim();
                        String ports = parts.length >= 3 ? parts[2].trim() : "";
                        nodes.add(new NodeStatus(name, status, ports, roleFor(name), status.startsWith("Up")));
                    }
                }
            }

            process.waitFor(3, TimeUnit.SECONDS);
        } catch (Exception e) {
            return nodes;
        } finally {
            if (process != null) {
                process.destroy();
            }
        }

        return nodes;
    }

    private static List<NodeStatus> expectedNodes() {
        List<NodeStatus> nodes = new ArrayList<>();
        List<String> names = Arrays.asList(
                "spark-master",
                "spark-worker1",
                "spark-worker2",
                "hadoop-master",
                "hadoop-worker1",
                "hadoop-worker2",
                "hadoop-resourcemanager",
                "hadoop-nodemanager1",
                "hadoop-nodemanager2",
                "hadoop-historyserver"
        );

        for (String name : names) {
            nodes.add(new NodeStatus(name, "Non detecte par docker ps", "", roleFor(name), false));
        }
        return nodes;
    }

    private static String roleFor(String name) {
        if (name.startsWith("spark")) {
            return "Spark";
        }
        if (name.contains("resourcemanager") || name.contains("nodemanager")) {
            return "YARN";
        }
        if (name.startsWith("hadoop")) {
            return "Hadoop";
        }
        return "Autre";
    }

    private static String mapReduceJson(Path outputPath) throws IOException {
        StringBuilder json = new StringBuilder();
        json.append("{\"path\":\"").append(escape(outputPath.toString())).append("\",\"jobs\":[");

        for (int i = 0; i < MAP_REDUCE_FILES.size(); i++) {
            MapReduceFile file = MAP_REDUCE_FILES.get(i);
            Path path = outputPath.resolve(file.fileName);
            if (i > 0) {
                json.append(',');
            }
            json.append("{\"title\":\"").append(escape(file.title))
                    .append("\",\"file\":\"").append(escape(file.fileName))
                    .append("\",\"metric\":\"").append(escape(file.metric))
                    .append("\",\"exists\":").append(Files.isRegularFile(path))
                    .append(",\"rows\":");
            json.append(mapReduceRowsJson(path));
            json.append('}');
        }

        json.append("]}");
        return json.toString();
    }

    private static String mapReduceRowsJson(Path path) throws IOException {
        if (!Files.isRegularFile(path)) {
            return "[]";
        }

        List<GenericResult> rows = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                String trimmed = line.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }

                String[] parts = trimmed.split("\\t", -1);
                if (parts.length < 2) {
                    parts = trimmed.split("\\s+", 2);
                }
                if (parts.length >= 2) {
                    rows.add(new GenericResult(parts[0].trim(), parseDouble(parts[1].trim())));
                }
            }
        }

        rows.sort(Comparator.comparing(row -> row.label));
        StringBuilder json = new StringBuilder();
        json.append('[');
        for (int i = 0; i < rows.size(); i++) {
            GenericResult row = rows.get(i);
            if (i > 0) {
                json.append(',');
            }
            json.append("{\"label\":\"").append(escape(row.label))
                    .append("\",\"value\":").append(formatNumber(row.value))
                    .append('}');
        }
        json.append(']');
        return json.toString();
    }

    private static String sparkJson(Path outputPath) throws IOException {
        Path resultFile = findLatestSparkResultFile(outputPath);
        if (resultFile == null) {
            return "{\"updatedAt\":\"\",\"source\":\"\",\"rows\":[]}";
        }

        List<SparkResult> rows = readSparkRows(resultFile);
        rows.sort(Comparator.comparing(row -> row.ville));

        StringBuilder json = new StringBuilder();
        json.append("{\"updatedAt\":\"")
                .append(escape(Files.getLastModifiedTime(resultFile).toString()))
                .append("\",\"source\":\"")
                .append(escape(resultFile.getFileName().toString()))
                .append("\",\"rows\":[");

        for (int i = 0; i < rows.size(); i++) {
            SparkResult row = rows.get(i);
            if (i > 0) {
                json.append(',');
            }
            json.append("{\"ville\":\"")
                    .append(escape(row.ville))
                    .append("\",\"chiffreAffairesTotal\":")
                    .append(formatNumber(row.chiffreAffairesTotal))
                    .append(",\"quantiteTotale\":")
                    .append(row.quantiteTotale)
                    .append('}');
        }
        json.append("]}");

        return json.toString();
    }

    private static Path findLatestSparkResultFile(Path outputPath) throws IOException {
        if (!Files.isDirectory(outputPath)) {
            return null;
        }

        try (Stream<Path> files = Files.list(outputPath)) {
            return files
                    .filter(path -> Files.isRegularFile(path)
                            && path.getFileName().toString().startsWith("part-")
                            && path.getFileName().toString().endsWith(".csv"))
                    .max(Comparator.comparing(path -> {
                        try {
                            return Files.getLastModifiedTime(path);
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    }))
                    .orElse(null);
        }
    }

    private static List<SparkResult> readSparkRows(Path csvFile) throws IOException {
        List<SparkResult> rows = new ArrayList<>();

        try (BufferedReader reader = Files.newBufferedReader(csvFile, StandardCharsets.UTF_8)) {
            String line;
            boolean firstLine = true;
            while ((line = reader.readLine()) != null) {
                if (firstLine) {
                    firstLine = false;
                    continue;
                }

                String[] parts = line.split(";", -1);
                if (parts.length < 3 || parts[0].trim().isEmpty()) {
                    continue;
                }

                rows.add(new SparkResult(
                        parts[0].trim(),
                        parseDouble(parts[1].trim()),
                        (long) parseDouble(parts[2].trim())
                ));
            }
        }

        return rows;
    }

    private static double parseDouble(String value) {
        return Double.parseDouble(value.replace(',', '.'));
    }

    private static void send(HttpExchange exchange, int status, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        Headers headers = exchange.getResponseHeaders();
        headers.set("Content-Type", contentType);
        headers.set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }

    private static String escape(String value) {
        return value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r");
    }

    private static String formatNumber(double value) {
        return String.format(Locale.US, "%.2f", value);
    }

    private static String page() {
        return "<!doctype html>\n"
                + "<html lang=\"fr\">\n"
                + "<head>\n"
                + "  <meta charset=\"utf-8\">\n"
                + "  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n"
                + "  <title>Dashboard Big Data</title>\n"
                + "  <style>\n"
                + "    :root { color-scheme: light; --ink:#202124; --muted:#667085; --line:#d9dee7; --bg:#f6f7f9; --panel:#ffffff; --green:#23835a; --red:#b42318; --blue:#2563eb; --teal:#0f766e; --amber:#b7791f; }\n"
                + "    * { box-sizing: border-box; }\n"
                + "    body { margin:0; font-family: Arial, Helvetica, sans-serif; color:var(--ink); background:var(--bg); }\n"
                + "    header { background:#ffffff; border-bottom:1px solid var(--line); }\n"
                + "    .wrap { width:min(1200px, calc(100% - 32px)); margin:0 auto; }\n"
                + "    .top { min-height:88px; display:flex; align-items:center; justify-content:space-between; gap:20px; }\n"
                + "    h1 { margin:0; font-size:26px; line-height:1.2; letter-spacing:0; }\n"
                + "    .sub { margin-top:6px; color:var(--muted); font-size:14px; }\n"
                + "    .status { display:flex; align-items:center; gap:8px; color:var(--muted); font-size:14px; white-space:nowrap; }\n"
                + "    .dot { width:10px; height:10px; border-radius:50%; background:var(--amber); }\n"
                + "    .dot.ok { background:var(--green); }\n"
                + "    .dot.bad { background:var(--red); }\n"
                + "    main { padding:24px 0 36px; display:grid; gap:18px; }\n"
                + "    .summary { display:grid; grid-template-columns:repeat(4, minmax(0, 1fr)); gap:12px; }\n"
                + "    .metric, .panel { background:var(--panel); border:1px solid var(--line); border-radius:8px; }\n"
                + "    .metric { padding:16px; }\n"
                + "    .metric span { display:block; color:var(--muted); font-size:13px; margin-bottom:8px; }\n"
                + "    .metric strong { font-size:24px; line-height:1.1; }\n"
                + "    .panel { overflow:hidden; }\n"
                + "    .panel-head { display:flex; align-items:center; justify-content:space-between; gap:12px; padding:14px 16px; border-bottom:1px solid var(--line); }\n"
                + "    .panel h2 { margin:0; font-size:16px; }\n"
                + "    .panel-note { color:var(--muted); font-size:13px; }\n"
                + "    .nodes { display:grid; grid-template-columns:repeat(auto-fit, minmax(220px, 1fr)); gap:10px; padding:14px 16px; }\n"
                + "    .node { border:1px solid var(--line); border-radius:8px; padding:12px; display:grid; gap:8px; }\n"
                + "    .node-top { display:flex; justify-content:space-between; gap:10px; align-items:center; }\n"
                + "    .badge { border-radius:999px; padding:3px 8px; font-size:12px; color:#ffffff; background:var(--red); }\n"
                + "    .badge.ok { background:var(--green); }\n"
                + "    .role { color:var(--muted); font-size:12px; }\n"
                + "    .ports { color:var(--muted); font-size:12px; overflow-wrap:anywhere; }\n"
                + "    .two-col { display:grid; grid-template-columns:1fr 1fr; gap:18px; align-items:start; }\n"
                + "    .job-list { display:grid; gap:12px; padding:14px 16px; }\n"
                + "    .job { border:1px solid var(--line); border-radius:8px; overflow:hidden; }\n"
                + "    .job h3 { margin:0; padding:11px 12px; font-size:14px; background:#fbfcfd; border-bottom:1px solid var(--line); display:flex; justify-content:space-between; gap:10px; }\n"
                + "    .file { color:var(--muted); font-weight:400; font-size:12px; }\n"
                + "    table { width:100%; border-collapse:collapse; }\n"
                + "    th, td { padding:10px 12px; border-bottom:1px solid var(--line); text-align:left; font-size:14px; }\n"
                + "    th { color:var(--muted); font-weight:700; background:#fbfcfd; }\n"
                + "    td.num, th.num { text-align:right; font-variant-numeric:tabular-nums; }\n"
                + "    tr:last-child td { border-bottom:0; }\n"
                + "    .bars { padding:14px 16px 18px; display:grid; gap:14px; }\n"
                + "    .bar-row { display:grid; gap:6px; }\n"
                + "    .bar-label { display:flex; justify-content:space-between; gap:12px; font-size:13px; color:var(--muted); }\n"
                + "    .track { height:10px; background:#e8edf5; border-radius:999px; overflow:hidden; }\n"
                + "    .fill { height:100%; background:var(--blue); border-radius:999px; min-width:2px; }\n"
                + "    .fill.teal { background:var(--teal); }\n"
                + "    .empty { padding:24px 16px; color:var(--muted); text-align:center; }\n"
                + "    @media (max-width: 860px) { .top { align-items:flex-start; flex-direction:column; padding:18px 0; } .summary, .two-col { grid-template-columns:1fr; } .status { white-space:normal; } }\n"
                + "  </style>\n"
                + "</head>\n"
                + "<body>\n"
                + "  <header><div class=\"wrap top\"><div><h1>Dashboard Big Data</h1><div class=\"sub\">MapReduce, Spark Streaming et etat des noeuds</div></div><div class=\"status\"><span id=\"dot\" class=\"dot\"></span><span id=\"status\">Chargement...</span></div></div></header>\n"
                + "  <main class=\"wrap\">\n"
                + "    <section class=\"summary\">\n"
                + "      <div class=\"metric\"><span>Noeuds actifs</span><strong id=\"runningNodes\">0/0</strong></div>\n"
                + "      <div class=\"metric\"><span>CA Spark</span><strong id=\"sparkCa\">0.00</strong></div>\n"
                + "      <div class=\"metric\"><span>Quantite Spark</span><strong id=\"sparkQty\">0</strong></div>\n"
                + "      <div class=\"metric\"><span>Jobs MapReduce</span><strong id=\"mrJobs\">0</strong></div>\n"
                + "    </section>\n"
                + "    <section class=\"panel\"><div class=\"panel-head\"><h2>Etat des noeuds</h2><span class=\"panel-note\">docker ps</span></div><div id=\"nodes\" class=\"nodes\"></div></section>\n"
                + "    <section class=\"two-col\">\n"
                + "      <div class=\"panel\"><div class=\"panel-head\"><h2>Resultats MapReduce</h2><span class=\"panel-note\">data/output_v*.txt</span></div><div id=\"mapReduce\" class=\"job-list\"></div></div>\n"
                + "      <div class=\"panel\"><div class=\"panel-head\"><h2>Resultats Spark Streaming</h2><span id=\"sparkSource\" class=\"panel-note\"></span></div><div id=\"sparkTable\"></div><div id=\"sparkBars\" class=\"bars\"></div></div>\n"
                + "    </section>\n"
                + "  </main>\n"
                + "  <script>\n"
                + "    const fmtMoney = new Intl.NumberFormat('fr-FR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });\n"
                + "    const fmtInt = new Intl.NumberFormat('fr-FR');\n"
                + "    async function loadDashboard() {\n"
                + "      const dot = document.getElementById('dot');\n"
                + "      const status = document.getElementById('status');\n"
                + "      try {\n"
                + "        const response = await fetch('/api/dashboard', { cache: 'no-store' });\n"
                + "        const data = await response.json();\n"
                + "        const sparkRows = data.spark.rows || [];\n"
                + "        const sparkCa = sparkRows.reduce((sum, row) => sum + row.chiffreAffairesTotal, 0);\n"
                + "        const sparkQty = sparkRows.reduce((sum, row) => sum + row.quantiteTotale, 0);\n"
                + "        const mrJobs = (data.mapReduce.jobs || []).filter(job => job.exists).length;\n"
                + "        document.getElementById('runningNodes').textContent = `${data.nodes.running}/${data.nodes.total}`;\n"
                + "        document.getElementById('sparkCa').textContent = fmtMoney.format(sparkCa);\n"
                + "        document.getElementById('sparkQty').textContent = fmtInt.format(sparkQty);\n"
                + "        document.getElementById('mrJobs').textContent = fmtInt.format(mrJobs);\n"
                + "        renderNodes(data.nodes.items || []);\n"
                + "        renderMapReduce(data.mapReduce.jobs || []);\n"
                + "        renderSpark(data.spark);\n"
                + "        dot.className = data.nodes.running > 0 ? 'dot ok' : 'dot bad';\n"
                + "        status.textContent = `A jour - ${new Date().toLocaleTimeString('fr-FR')}`;\n"
                + "      } catch (error) {\n"
                + "        dot.className = 'dot bad';\n"
                + "        status.textContent = 'Erreur de lecture du dashboard';\n"
                + "      }\n"
                + "    }\n"
                + "    function renderNodes(nodes) {\n"
                + "      const target = document.getElementById('nodes');\n"
                + "      if (!nodes.length) { target.innerHTML = '<div class=\"empty\">Aucun conteneur detecte.</div>'; return; }\n"
                + "      target.innerHTML = nodes.map(node => `<div class=\"node\"><div class=\"node-top\"><strong>${escapeHtml(node.name)}</strong><span class=\"badge ${node.running ? 'ok' : ''}\">${node.running ? 'Running' : 'Stopped'}</span></div><div class=\"role\">${escapeHtml(node.role)} - ${escapeHtml(node.status)}</div><div class=\"ports\">${escapeHtml(node.ports || 'Aucun port expose')}</div></div>`).join('');\n"
                + "    }\n"
                + "    function renderMapReduce(jobs) {\n"
                + "      const target = document.getElementById('mapReduce');\n"
                + "      if (!jobs.length) { target.innerHTML = '<div class=\"empty\">Aucun fichier MapReduce configure.</div>'; return; }\n"
                + "      target.innerHTML = jobs.map(job => `<article class=\"job\"><h3><span>${escapeHtml(job.title)}</span><span class=\"file\">${escapeHtml(job.file)}</span></h3>${renderGenericTable(job.rows, job.metric, job.exists)}</article>`).join('');\n"
                + "    }\n"
                + "    function renderGenericTable(rows, metric, exists) {\n"
                + "      if (!exists) return '<div class=\"empty\">Fichier non trouve.</div>';\n"
                + "      if (!rows.length) return '<div class=\"empty\">Aucune ligne a afficher.</div>';\n"
                + "      const heading = metric === 'quantite' ? 'Quantite' : 'Chiffre d\\'affaires';\n"
                + "      return `<table><thead><tr><th>Cle</th><th class=\"num\">${heading}</th></tr></thead><tbody>${rows.map(row => `<tr><td>${escapeHtml(row.label)}</td><td class=\"num\">${formatMetric(row.value, metric)}</td></tr>`).join('')}</tbody></table>`;\n"
                + "    }\n"
                + "    function renderSpark(spark) {\n"
                + "      const rows = spark.rows || [];\n"
                + "      document.getElementById('sparkSource').textContent = spark.source || 'Aucun fichier Spark';\n"
                + "      const table = document.getElementById('sparkTable');\n"
                + "      if (!rows.length) { table.innerHTML = '<div class=\"empty\">Lance Spark Streaming puis copie les CSV dans streaming/input.</div>'; document.getElementById('sparkBars').innerHTML = ''; return; }\n"
                + "      table.innerHTML = `<table><thead><tr><th>Ville</th><th class=\"num\">Chiffre d'affaires</th><th class=\"num\">Quantite</th></tr></thead><tbody>${rows.map(row => `<tr><td>${escapeHtml(row.ville)}</td><td class=\"num\">${fmtMoney.format(row.chiffreAffairesTotal)}</td><td class=\"num\">${fmtInt.format(row.quantiteTotale)}</td></tr>`).join('')}</tbody></table>`;\n"
                + "      renderBars(rows);\n"
                + "    }\n"
                + "    function renderBars(rows) {\n"
                + "      const target = document.getElementById('sparkBars');\n"
                + "      const max = Math.max(0, ...rows.map(row => row.chiffreAffairesTotal));\n"
                + "      target.innerHTML = rows.map(row => { const width = max ? Math.max(3, (row.chiffreAffairesTotal / max) * 100) : 0; return `<div class=\"bar-row\"><div class=\"bar-label\"><strong>${escapeHtml(row.ville)}</strong><span>${fmtMoney.format(row.chiffreAffairesTotal)}</span></div><div class=\"track\"><div class=\"fill teal\" style=\"width:${width}%\"></div></div></div>`; }).join('');\n"
                + "    }\n"
                + "    function formatMetric(value, metric) { return metric === 'quantite' ? fmtInt.format(value) : fmtMoney.format(value); }\n"
                + "    function escapeHtml(value) { return String(value).replace(/[&<>'\"]/g, char => ({ '&':'&amp;', '<':'&lt;', '>':'&gt;', \"'\":'&#39;', '\"':'&quot;' }[char])); }\n"
                + "    loadDashboard();\n"
                + "    setInterval(loadDashboard, 3000);\n"
                + "  </script>\n"
                + "</body>\n"
                + "</html>\n";
    }

    private static class MapReduceFile {
        private final String title;
        private final String fileName;
        private final String metric;

        MapReduceFile(String title, String fileName, String metric) {
            this.title = title;
            this.fileName = fileName;
            this.metric = metric;
        }
    }

    private static class ServerBinding {
        private final HttpServer server;
        private final int port;

        ServerBinding(HttpServer server, int port) {
            this.server = server;
            this.port = port;
        }
    }

    private static class GenericResult {
        private final String label;
        private final double value;

        GenericResult(String label, double value) {
            this.label = label;
            this.value = value;
        }
    }

    private static class SparkResult {
        private final String ville;
        private final double chiffreAffairesTotal;
        private final long quantiteTotale;

        SparkResult(String ville, double chiffreAffairesTotal, long quantiteTotale) {
            this.ville = ville;
            this.chiffreAffairesTotal = chiffreAffairesTotal;
            this.quantiteTotale = quantiteTotale;
        }
    }

    private static class NodeStatus {
        private final String name;
        private final String status;
        private final String ports;
        private final String role;
        private final boolean running;

        NodeStatus(String name, String status, String ports, String role, boolean running) {
            this.name = name;
            this.status = status;
            this.ports = ports;
            this.role = role;
            this.running = running;
        }
    }
}
