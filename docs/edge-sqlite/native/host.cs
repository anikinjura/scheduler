using System;
using System.IO;
using System.Diagnostics;
class RegisteredEdgeHost {
  static int Main(string[] args) {
    string root = AppDomain.CurrentDomain.BaseDirectory;
    if (File.Exists(Path.Combine(root,"STOP"))) return 2;
    if (args.Length < 1 || !System.Text.RegularExpressions.Regex.IsMatch(
        args[0], @"\Achrome-extension://[a-p]{32}/\z")) return 2;
    // The registered Python entry point checks the exact origin against S1 and HKCU.
    var start = new ProcessStartInfo(Path.Combine(root,@"venv\Scripts\python.exe"),
        "-I -B -c \"import sys; sys.path.insert(0,'repo'); " +
        "from scheduler_runner.tasks.edge_capture.native_host import main; " +
        "sys.exit(main())\" --registered " + args[0]);
    start.UseShellExecute = false;
    start.CreateNoWindow = true;
    start.RedirectStandardInput = true;
    start.RedirectStandardOutput = true;
    start.WorkingDirectory = root;
    var reader = new BinaryReader(Console.OpenStandardInput());
    int size = reader.ReadInt32();
    if (size < 1 || size > 135168) return 3;
    byte[] packet = reader.ReadBytes(size);
    if (packet.Length != size) return 3;
    using (var child=Process.Start(start)) {
      // Browser keeps stdin open until it receives the host response.
      using (var writer = new BinaryWriter(child.StandardInput.BaseStream)) {
        writer.Write(size);
        writer.Write(packet);
      }
      child.StandardOutput.BaseStream.CopyTo(Console.OpenStandardOutput());
      child.WaitForExit();
      return child.ExitCode;
    }
  }
}
