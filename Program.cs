using System.Net;
using System.Net.Sockets;
using System.Text;

const int port = 5000;

var listener = new TcpListener(IPAddress.Any, port);
var clients = new Dictionary<TcpClient, StreamWriter>();
var clientsLock = new object();

listener.Start();

Console.WriteLine($"TCP Chat Server is running on port {port}.");
Console.WriteLine("Waiting for clients...");

while (true)
{
    TcpClient client = await listener.AcceptTcpClientAsync();
    NetworkStream stream = client.GetStream();

    var reader = new StreamReader(stream, Encoding.UTF8);
    var writer = new StreamWriter(stream, new UTF8Encoding(false)) { AutoFlush = true };

    lock (clientsLock)
    {
        clients.Add(client, writer);
    }

    Console.WriteLine($"Client connected: {client.Client.RemoteEndPoint}");

    // Each client is handled independently.
    _ = HandleClientAsync(client, reader);
}

async Task HandleClientAsync(TcpClient client, StreamReader reader)
{
    try
    {
        string? message;

        while ((message = await reader.ReadLineAsync()) != null)
        {
            Console.WriteLine($"Received: {message}");
            await BroadcastToOtherClientsAsync(client, message);
        }
    }
    catch (IOException)
    {
        // The client may close the connection unexpectedly.
    }
    catch (SocketException)
    {
        // The network connection may be interrupted.
    }
    finally
    {
        lock (clientsLock)
        {
            clients.Remove(client);
        }

        reader.Dispose();
        client.Close();
        Console.WriteLine("A client disconnected.");
    }
}

async Task BroadcastToOtherClientsAsync(TcpClient sender, string message)
{
    List<StreamWriter> recipientWriters;

    lock (clientsLock)
    {
        recipientWriters = clients
            .Where(pair => pair.Key != sender)
            .Select(pair => pair.Value)
            .ToList();
    }

    foreach (StreamWriter writer in recipientWriters)
    {
        try
        {
            await writer.WriteLineAsync(message);
        }
        catch (IOException)
        {
            // Ignore a client that disconnected while the message was being sent.
        }
        catch (ObjectDisposedException)
        {
            // Ignore a writer that has already been closed.
        }
    }
}
