// Program.cs (Sender)
using System;
using System.IO;
using System.IO.Pipes;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace ProcessSender
{
    class Program
    {
        private const string PipeName = "messagepipe";
        private static CancellationTokenSource _cts = new CancellationTokenSource();

        static async Task Main(string[] args)
        {
            Console.WriteLine("=== ПРОЦЕСС-ОТПРАВИТЕЛЬ ===");
            Console.WriteLine("Команды:");
            Console.WriteLine("  text <сообщение>  - Отправить текстовое сообщение");
            Console.WriteLine("  file <путь>       - Отправить файл");
            Console.WriteLine("  eof               - Отправить сигнал завершения");
            Console.WriteLine("  exit              - Выйти из программы");
            Console.WriteLine();

            Console.CancelKeyPress += (sender, e) =>
            {
                Console.WriteLine("\nПолучен сигнал завершения...");
                _cts.Cancel();
                e.Cancel = true;
            };

            await RunSenderAsync(_cts.Token);
        }

        static async Task RunSenderAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    using (var client = new NamedPipeClientStream(".", PipeName, PipeDirection.InOut, PipeOptions.Asynchronous))
                    {
                        Console.WriteLine("Подключение к получателю...");
                        await client.ConnectAsync(5000, cancellationToken);
                        Console.WriteLine("Подключено!\n");

                        await HandleUserInputAsync(client, cancellationToken);
                    }
                }
                catch (TimeoutException)
                {
                    Console.WriteLine("Не удалось подключиться к получателю. Убедитесь, что получатель запущен.");
                    await Task.Delay(3000, cancellationToken);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Ошибка: {ex.Message}");
                    await Task.Delay(1000, cancellationToken);
                }
            }
        }

        static async Task HandleUserInputAsync(NamedPipeClientStream client, CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested && client.IsConnected)
            {
                Console.Write("> ");
                string input = await Task.Run(() => Console.ReadLine(), cancellationToken);

                if (string.IsNullOrWhiteSpace(input))
                    continue;

                var parts = input.Split(new[] { ' ' }, 2);
                string command = parts[0].ToLower();

                try
                {
                    switch (command)
                    {
                        case "text":
                            if (parts.Length < 2)
                            {
                                Console.WriteLine("Использование: text <сообщение>");
                                break;
                            }
                            await SendTextMessageAsync(client, parts[1], cancellationToken);
                            break;

                        case "file":
                            if (parts.Length < 2)
                            {
                                Console.WriteLine("Использование: file <путь_к_файлу>");
                                break;
                            }
                            await SendFileAsync(client, parts[1], cancellationToken);
                            break;

                        case "eof":
                            await SendEOFAsync(client, cancellationToken);
                            Console.WriteLine("EOF сигнал отправлен");
                            return;

                        case "exit":
                            Console.WriteLine("Завершение работы...");
                            _cts.Cancel();
                            return;

                        default:
                            Console.WriteLine("Неизвестная команда. Доступные команды: text, file, eof, exit");
                            break;
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Ошибка при отправке: {ex.Message}");
                    break;
                }
            }
        }

        static async Task SendTextMessageAsync(NamedPipeClientStream client, string message, CancellationToken cancellationToken)
        {
            byte[] messageBytes = Encoding.UTF8.GetBytes(message);

            await client.WriteAsync(new byte[] { (byte)MessageType.Text }, 0, 1, cancellationToken);

            byte[] lengthBytes = BitConverter.GetBytes(messageBytes.Length);
            await client.WriteAsync(lengthBytes, 0, 4, cancellationToken);

            await client.WriteAsync(messageBytes, 0, messageBytes.Length, cancellationToken);
            await client.FlushAsync(cancellationToken);

            Console.WriteLine($"Текстовое сообщение отправлено: \"{message}\"");
        }

        static async Task SendFileAsync(NamedPipeClientStream client, string filePath, CancellationToken cancellationToken)
        {
            if (!File.Exists(filePath))
            {
                Console.WriteLine($"Файл не найден: {filePath}");
                return;
            }

            var fileInfo = new FileInfo(filePath);
            string fileName = Path.GetFileName(filePath);
            byte[] fileNameBytes = Encoding.UTF8.GetBytes(fileName);
            long fileSize = fileInfo.Length;

            Console.WriteLine($"\nОтправка файла: {fileName} ({FormatFileSize(fileSize)})");

            await client.WriteAsync(new byte[] { (byte)MessageType.File }, 0, 1, cancellationToken);

            byte[] fileNameLengthBytes = BitConverter.GetBytes(fileNameBytes.Length);
            await client.WriteAsync(fileNameLengthBytes, 0, 4, cancellationToken);
            await client.WriteAsync(fileNameBytes, 0, fileNameBytes.Length, cancellationToken);

            byte[] fileSizeBytes = BitConverter.GetBytes(fileSize);
            await client.WriteAsync(fileSizeBytes, 0, 8, cancellationToken);

            long totalBytesSent = 0;
            var buffer = new byte[8192];

            using (var fileStream = new FileStream(filePath, FileMode.Open, FileAccess.Read))
            {
                int bytesRead;
                while ((bytesRead = await fileStream.ReadAsync(buffer, 0, buffer.Length, cancellationToken)) > 0)
                {
                    await client.WriteAsync(buffer, 0, bytesRead, cancellationToken);
                    totalBytesSent += bytesRead;

                    int progress = (int)(totalBytesSent * 100 / fileSize);
                    Console.Write($"\rПрогресс: {progress}% ({FormatFileSize(totalBytesSent)} / {FormatFileSize(fileSize)})");
                }
            }

            await client.FlushAsync(cancellationToken);
            Console.WriteLine($"\nФайл успешно отправлен!\n");
        }

        static async Task SendEOFAsync(NamedPipeClientStream client, CancellationToken cancellationToken)
        {
            await client.WriteAsync(new byte[] { (byte)MessageType.EOF }, 0, 1, cancellationToken);
            await client.FlushAsync(cancellationToken);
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