package kafka;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import kafka.protocol.ExchangeMapper;

public class Main {
  private static final int PORT = 9092;

  static void main(String[] args) throws IOException {
    System.err.println("Logs from your program will appear here!");
    ExchangeMapper exchangeMapper = new ExchangeMapper();

    try (ServerSocket serverSocket = createServerSocket(PORT)) {
      try (Socket clientSocket = serverSocket.accept()) {
        Client client =
            new Client(
                clientSocket.getInputStream(), clientSocket.getOutputStream(), exchangeMapper);
        client.exchange();
      }
    }
  }

  static ServerSocket createServerSocket(int port) throws IOException {
    ServerSocket serverSocket = new ServerSocket();
    serverSocket.setReuseAddress(true);
    serverSocket.bind(new InetSocketAddress(port));
    return serverSocket;
  }
}
