package com.vorix.contextservice.integration;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Deterministic raw-TCP byte-forwarding proxy for AUDIT-05 physical fault injection.
 *
 * When cutAllConnections() is invoked:
 * - The listening ServerSocket is closed (new connections immediately fail with ConnectException).
 * - All active client <-> target TCP sockets are forcibly closed (in-flight requests fail with SocketException/EOF).
 * When restoreConnections() is invoked:
 * - The ServerSocket re-binds on the exact same listenPort (SO_REUSEADDR=true) and resumes forwarding.
 */
final class TcpCuttableProxy implements Closeable {

    private final String targetHost;
    private final int targetPort;
    private final int listenPort;
    private final Set<Socket> activeSockets = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean open = new AtomicBoolean(false);
    private volatile ServerSocket serverSocket;
    private volatile Thread acceptThread;

    TcpCuttableProxy(String targetHost, int targetPort) throws IOException {
        this.targetHost = targetHost;
        this.targetPort = targetPort;
        ServerSocket initial = new ServerSocket();
        initial.setReuseAddress(true);
        initial.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
        this.listenPort = initial.getLocalPort();
        this.serverSocket = initial;
        this.open.set(true);
        startAcceptLoop(initial);
    }

    int getListenPort() {
        return listenPort;
    }

    boolean isOpen() {
        return open.get();
    }

    synchronized void cutAllConnections() {
        open.set(false);
        ServerSocket ss = this.serverSocket;
        this.serverSocket = null;
        closeQuietly(ss);
        for (Socket s : activeSockets) {
            closeQuietly(s);
        }
        activeSockets.clear();
    }

    synchronized void restoreConnections() throws IOException {
        if (open.get()) {
            return;
        }
        ServerSocket ss = new ServerSocket();
        ss.setReuseAddress(true);
        ss.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), listenPort));
        this.serverSocket = ss;
        this.open.set(true);
        startAcceptLoop(ss);
    }

    @Override
    public void close() {
        cutAllConnections();
    }

    private void startAcceptLoop(ServerSocket ss) {
        Thread t = new Thread(() -> {
            while (open.get() && !ss.isClosed()) {
                try {
                    Socket client = ss.accept();
                    if (!open.get()) {
                        closeQuietly(client);
                        break;
                    }
                    Socket target = new Socket(targetHost, targetPort);
                    activeSockets.add(client);
                    activeSockets.add(target);
                    pipeAsync(client, target);
                    pipeAsync(target, client);
                } catch (IOException ignored) {
                    // Expected when ServerSocket is closed by cutAllConnections()
                }
            }
        }, "tcp-cuttable-proxy-" + listenPort);
        t.setDaemon(true);
        this.acceptThread = t;
        t.start();
    }

    private void pipeAsync(Socket inSock, Socket outSock) {
        Thread t = new Thread(() -> {
            byte[] buf = new byte[8192];
            try (InputStream in = inSock.getInputStream(); OutputStream out = outSock.getOutputStream()) {
                int n;
                while ((n = in.read(buf)) != -1) {
                    out.write(buf, 0, n);
                    out.flush();
                }
            } catch (IOException ignored) {
            } finally {
                activeSockets.remove(inSock);
                activeSockets.remove(outSock);
                closeQuietly(inSock);
                closeQuietly(outSock);
            }
        }, "tcp-proxy-pipe-" + listenPort);
        t.setDaemon(true);
        t.start();
    }

    private static void closeQuietly(Closeable c) {
        if (c != null) {
            try {
                c.close();
            } catch (IOException ignored) {
            }
        }
    }
}
