package com.abrahim.qclog;

import org.apache.cordova.CallbackContext;
import org.apache.cordova.CordovaPlugin;
import org.apache.cordova.PluginResult;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.Charset;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Tiny local-network sync: one phone listens (host), others connect and exchange entries. One JSON line each way. */
public class QCSync extends CordovaPlugin {
    private static final Charset UTF8 = Charset.forName("UTF-8");
    private ServerSocket server;
    private volatile boolean running = false;
    private final LinkedHashMap<String, String> store = new LinkedHashMap<String, String>();
    private final Set<String> clients = new HashSet<String>();
    private CallbackContext eventCb;

    @Override
    public boolean execute(String action, final JSONArray args, final CallbackContext cb) throws JSONException {
        if ("startServer".equals(action)) {
            final int port = args.getInt(0);
            final JSONArray items = args.getJSONArray(1);
            cordova.getThreadPool().execute(new Runnable() { public void run() { startServer(port, items, cb); } });
            return true;
        } else if ("push".equals(action)) {
            mergeInto(args.getJSONArray(0));
            cb.success();
            return true;
        } else if ("stopServer".equals(action)) {
            stopServer();
            cb.success();
            return true;
        } else if ("copy".equals(action)) {
            final String text = args.optString(0, "");
            cordova.getActivity().runOnUiThread(new Runnable() {
                public void run() {
                    try {
                        android.content.ClipboardManager cm = (android.content.ClipboardManager)
                            cordova.getActivity().getSystemService(android.content.Context.CLIPBOARD_SERVICE);
                        cm.setPrimaryClip(android.content.ClipData.newPlainText("QC report", text));
                        cb.success(true);
                    } catch (Throwable t) {
                        cb.error("clipboard: " + t);
                    }
                }
            });
            return true;
        } else if ("sync".equals(action)) {
            final String host = args.getString(0);
            final int port = args.getInt(1);
            final String dev = args.getString(2);
            final JSONArray items = args.getJSONArray(3);
            cordova.getThreadPool().execute(new Runnable() { public void run() { doSync(host, port, dev, items, cb); } });
            return true;
        }
        return false;
    }

    private synchronized JSONArray mergeInto(JSONArray items) {
        JSONArray added = new JSONArray();
        for (int i = 0; i < items.length(); i++) {
            JSONObject o = items.optJSONObject(i);
            if (o == null) continue;
            String k = o.optString("k", null);
            String d = o.optString("d", null);
            if (k == null || d == null) continue;
            if (!store.containsKey(k)) { store.put(k, d); added.put(o); }
        }
        return added;
    }

    private synchronized JSONArray allItems() throws JSONException {
        JSONArray a = new JSONArray();
        for (Map.Entry<String, String> e : store.entrySet()) {
            JSONObject o = new JSONObject();
            o.put("k", e.getKey());
            o.put("d", e.getValue());
            a.put(o);
        }
        return a;
    }

    private void emit(JSONObject o) {
        if (eventCb == null) return;
        PluginResult r = new PluginResult(PluginResult.Status.OK, o);
        r.setKeepCallback(true);
        eventCb.sendPluginResult(r);
    }

    private synchronized void stopServer() {
        running = false;
        try { if (server != null) server.close(); } catch (Exception e) { }
        server = null;
        synchronized (this) { clients.clear(); store.clear(); }
        eventCb = null;
    }

    private void startServer(int port, JSONArray items, CallbackContext cb) {
        try {
            stopServer();
            synchronized (this) { store.clear(); clients.clear(); }
            mergeInto(items);
            ServerSocket ss = new ServerSocket();
            ss.setReuseAddress(true);
            ss.bind(new InetSocketAddress(port));
            server = ss;
            running = true;
            eventCb = cb;
            JSONObject st = new JSONObject();
            st.put("type", "started");
            st.put("clients", 0);
            st.put("items", new JSONArray());
            emit(st);
            while (running) {
                final Socket s = ss.accept();
                new Thread(new Runnable() { public void run() { handle(s); } }).start();
            }
        } catch (Exception e) {
            if (running || server == null) {
                try { cb.error("server: " + e.getMessage()); } catch (Exception x) { }
            }
        }
    }

    private void handle(Socket s) {
        try {
            s.setSoTimeout(15000);
            BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream(), UTF8));
            String line = in.readLine();
            if (line == null) return;
            JSONObject req = new JSONObject(line);
            if (req.optInt("qc", 0) != 1) return;
            String dev = req.optString("id", s.getInetAddress().getHostAddress());
            JSONArray added = mergeInto(req.optJSONArray("items") == null ? new JSONArray() : req.optJSONArray("items"));
            int n;
            synchronized (this) { clients.add(dev); n = clients.size(); }
            JSONObject resp = new JSONObject();
            resp.put("qc", 1);
            resp.put("items", allItems());
            OutputStream out = s.getOutputStream();
            out.write((resp.toString() + "\n").getBytes(UTF8));
            out.flush();
            JSONObject ev = new JSONObject();
            ev.put("type", "update");
            ev.put("clients", n);
            ev.put("items", added);
            emit(ev);
        } catch (Exception e) {
            // ignore broken connection
        } finally {
            try { s.close(); } catch (Exception e) { }
        }
    }

    private void doSync(String host, int port, String dev, JSONArray items, CallbackContext cb) {
        Socket s = new Socket();
        try {
            s.connect(new InetSocketAddress(host, port), 2500);
            s.setSoTimeout(15000);
            JSONObject req = new JSONObject();
            req.put("qc", 1);
            req.put("id", dev);
            req.put("items", items);
            OutputStream out = s.getOutputStream();
            out.write((req.toString() + "\n").getBytes(UTF8));
            out.flush();
            BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream(), UTF8));
            String line = in.readLine();
            if (line == null) { cb.error("no answer"); return; }
            JSONObject resp = new JSONObject(line);
            cb.success(resp.optJSONArray("items") == null ? new JSONArray() : resp.optJSONArray("items"));
        } catch (Exception e) {
            cb.error(String.valueOf(e.getMessage()));
        } finally {
            try { s.close(); } catch (Exception e) { }
        }
    }

    @Override
    public void onDestroy() { stopServer(); }
}
