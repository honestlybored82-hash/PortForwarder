package com.example.portforwarder;

import org.bukkit.plugin.java.JavaPlugin;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public class PortForwarderPlugin extends JavaPlugin {
    private static final int LISTEN_PORT = 44598;
    private static final int TARGET_PORT = 25565;
    private static final int MAX_CONNECTIONS = 50;

    private ServerSocket serverSocket;
    private ExecutorService pool;
    private final AtomicInteger activeConnections = new AtomicInteger(0);
    private volatile boolean running = false;

    @Override
    public void onEnable() {
        running = true;
        pool = Executors.newCachedThreadPool();

        pool.execute(() -> {
            try {
                serverSocket = new ServerSocket(LISTEN_PORT);
                getLogger().info("Listening on port " + LISTEN_PORT + " -> forwarding to 127.0.0.1:" + TARGET_PORT);

                while (running) {
                    Socket client = serverSocket.accept();
                    if (activeConnections.get() >= MAX_CONNECTIONS) {
                        closeQuietly(client);
                        continue;
                    }
                    activeConnections.incrementAndGet();
                    pool.execute(() -> handleClient(client));
                }
            } catch (Exception e) {
                if (running) {
                    getLogger().warning("PortForwarder stopped: " + e.getMessage());
                }
            }
        });
    }

    private void handleClient(Socket client) {
        try (Socket local = new Socket("127.0.0.1", TARGET_PORT)) {
            client.setTcpNoDelay(true);
            local.setTcpNoDelay(true);

            Thread toServer = new Thread(() -> pipe(client, local));
            Thread toClient = new Thread(() -> pipe(local, client));
            toServer.start();
            toClient.start();
            toServer.join();
            toClient.join();
        } catch (Exception ignored) {
        } finally {
            closeQuietly(client);
            activeConnections.decrementAndGet();
        }
    }

    private void pipe(Socket from, Socket to) {
        try {
            InputStream in = from.getInputStream();
            OutputStream out = to.getOutputStream();
            byte[] buffer = new byte[8192];
            int read;
            while ((read = in.read(buffer)) != -1) {
                out.write(buffer, 0, read);
                out.flush();
            }
        } catch (Exception ignored) {
        } finally {
            closeQuietly(from);
            closeQuietly(to);
        }
    }

    private void closeQuietly(Socket socket) {
        if (socket != null) {
            try {
                socket.close();
            } catch (Exception ignored) {
            }
        }
    }

    @Override
    public void onDisable() {
        running = false;
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (Exception ignored) {
            }
        }
        if (pool != null) {
            pool.shutdownNow();
        }
    }
}
