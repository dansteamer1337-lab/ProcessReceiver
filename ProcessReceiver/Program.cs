// Program.cs (Receiver)
using System;
using System.IO;
using System.IO.Pipes;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace ProcessReceiver
{
    class Program
    {
        private const string PipeName = "messagepipe";
        private static CancellationTokenSource _cts = new CancellationTokenSource();

        static async Task Main(string[] args)
        {
            Console.WriteLine("=== ПРОЦЕСС-ПОЛУЧАТЕЛЬ ===");
            Console.WriteLine("Ожидание подключения отправителя...");
            Console.WriteLine("Нажмите Ctrl+C для завершения\n");

            Console.CancelKeyPress += (sender, e) =>
            {
                Console.WriteLine("\nПолучен сигнал завершения...");
                _cts.Cancel();
                e.Cancel = true;
            };

            await RunReceiverAsync(_cts.Token);
        }

        static async Task RunReceiverAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    using (var server = new NamedPipeServerStream(
                        PipeName,
                        PipeDirection.InOut,
                        1,
                        PipeTransmissionMode.Byte,
                        PipeOptions.Asynchronous))
                    {
                        Console.WriteLine("Ожидание подключения клиента...");
                        await server.WaitForConnectionAsync(cancellationToken);
                        Console.WriteLine("Клиент подключен!");

                        await HandleClientAsync(server, cancellationToken);

                        Console.WriteLine("Клиент отключен. Ожидание нового подключения...\n");
                    }
                }
                catch (OperationCanceledException)
                {
                    Console.WriteLine("Работа получателя завершена.");
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Ошибка: {ex.Message}");
                    await Task.Delay(1000, cancellationToken);
                }
            }
        }

        static async Task HandleClientAsync(NamedPipeServerStream server, CancellationToken cancellationToken)
        {
            var buffer = new byte[4096];

            while (!cancellationToken.IsCancellationRequested && server.IsConnected)
            {
                try
                {
                    var typeBuffer = new byte[1];
                    int bytesRead = await ReadFullAsync(server, typeBuffer, 0, 1, cancellationToken);

                    if (bytesRead == 0)
                        break;

                    MessageType msgType = (MessageType)typeBuffer[0];

                    switch (msgType)
                    {
                        case MessageType.Text:
                            await ReceiveTextMessageAsync(server, cancellationToken);
                            break;
                        case MessageType.File:
                            await ReceiveFileAsync(server, cancellationToken);
                            break;
                        case MessageType.EOF:
                            Console.WriteLine("Получен сигнал EOF");
                            return;
                    }
                }
                catch (IOException ex)
                {
                    if (!cancellationToken.IsCancellationRequested)
                        Console.WriteLine($"Клиент разорвал соединение: {ex.Message}");
                    break;
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Ошибка при чтении: {ex.Message}");
                    break;
                }
            }
        }

        static async Task ReceiveTextMessageAsync(NamedPipeServerStream server, CancellationToken cancellationToken)
        {
            var lengthBuffer = new byte[4];
            await ReadFullAsync(server, lengthBuffer, 0, 4, cancellationToken);
            int messageLength = BitConverter.ToInt32(lengthBuffer, 0);

            var messageBuffer = new byte[messageLength];
            await ReadFullAsync(server, messageBuffer, 0, messageLength, cancellationToken);
            string message = Encoding.UTF8.GetString(messageBuffer);

            Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] Получено: {message}");
        }

        static async Task ReceiveFileAsync(NamedPipeServerStream server, CancellationToken cancellationToken)
        {
            var fileNameLengthBuffer = new byte[4];
            await ReadFullAsync(server, fileNameLengthBuffer, 0, 4, cancellationToken);
            int fileNameLength = BitConverter.ToInt32(fileNameLengthBuffer, 0);

            var fileNameBuffer = new byte[fileNameLength];
            await ReadFullAsync(server, fileNameBuffer, 0, fileNameLength, cancellationToken);
            string fileName = Encoding.UTF8.GetString(fileNameBuffer);

            var fileSizeBuffer = new byte[8];
            await ReadFullAsync(server, fileSizeBuffer, 0, 8, cancellationToken);
            long fileSize = BitConverter.ToInt64(fileSizeBuffer, 0);

            Console.WriteLine($"\nПолучение файла: {fileName} ({FormatFileSize(fileSize)})");

            string outputPath = $"received_{Path.GetFileName(fileName)}";
            long totalBytesRead = 0;

            using (var fileStream = new FileStream(outputPath, FileMode.Create, FileAccess.Write))
            {
                var buffer = new byte[8192];
                while (totalBytesRead < fileSize && !cancellationToken.IsCancellationRequested)
                {
                    int bytesToRead = (int)Math.Min(buffer.Length, fileSize - totalBytesRead);
                    int bytesRead = await server.ReadAsync(buffer, 0, bytesToRead, cancellationToken);

                    if (bytesRead == 0)
                        break;

                    await fileStream.WriteAsync(buffer, 0, bytesRead, cancellationToken);
                    totalBytesRead += bytesRead;

                    int progress = (int)(totalBytesRead * 100 / fileSize);
                    Console.Write($"\rПрогресс: {progress}% ({FormatFileSize(totalBytesRead)} / {FormatFileSize(fileSize)})");
                }
            }

            Console.WriteLine($"\nФайл сохранен как: {outputPath}\n");
        }

        static async Task<int> ReadFullAsync(Stream stream, byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            int totalBytesRead = 0;
            while (totalBytesRead < count)
            {
                int bytesRead = await stream.ReadAsync(buffer, offset + totalBytesRead, count - totalBytesRead, cancellationToken);
                if (bytesRead == 0)
                    return totalBytesRead;
                totalBytesRead += bytesRead;
            }
            return totalBytesRead;
        }

        static string FormatFileSize(long bytes)
        {
            string[] sizes = { "B", "KB", "MB", "GB" };
            double len = bytes;
            int order = 0;
            while (len >= 1024 && order < sizes.Length - 1)
            {
                order++;
                len = len / 1024;
            }
            return $"{len:0.##} {sizes[order]}";
        }
    }

    enum MessageType : byte
    {
        Text = 0x01,
        File = 0x02,
        EOF = 0x03
    }
}