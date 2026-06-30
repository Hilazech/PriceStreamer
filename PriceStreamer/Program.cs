using System;

namespace PriceStreamer
{
    internal class Program
    {
        static void Main(string[] args)
        {
            // Console.WriteLine("Hello World!");
            observerService service = new observerService();
            service.Subscribe();
        }
    }
}
