using Fmr.FrgnMarket.AtlasData.Types;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PriceStreamer
{
    public class RabbitMQ
    {
        ConnectionFactory _factory;
        IConnection _connection;
        IChannel _channel;
        AsyncEventingBasicConsumer _consumer;
        string _host;
        string _user;
        string _pwd;
        string _topic;
        string _routingKey;
        bool _isConsumer;
        bool _isready;
        int _port = -1;
        public bool IsReady => _isready;
        ILogger _logger;
        bool _isFmrLoggerEnabled;

        public event EventHandler<BasicDeliverEventArgs> Received;
        public event EventHandler<ShutdownEventArgs> ModelShutdown;

        public RabbitMQ(bool isFmrLoggerEnabled, ILogger logger, string host, string user, string pwd, string topic, string routingKey, bool isConsumer = false)
        {
            _isFmrLoggerEnabled = isFmrLoggerEnabled;
            _logger = logger;
            var parts = host.Split(':');
            _host = parts[0];
            if (parts.Length > 1)
            {
                if (!string.IsNullOrWhiteSpace(parts[1]) && int.TryParse(parts[1], out int p))
                {
                    _port = p;
                }
            }
            _user = user;
            _pwd = pwd;
            _topic = topic;
            _routingKey = routingKey;
            _isConsumer = isConsumer;
            InitRabbitMQ();
        }

        private void Error(string ex)
        {
            //if (_isFmrLoggerEnabled)
            //{
            //    Rts.Utilities.Factory.Logger.Error(ex);
            //}
            if (_logger == null)
            {
                Console.WriteLine(ex);
                return;
            }
            _logger.LogError(ex);
        }

        private void Error(Exception ex)
        {
            //if (_isFmrLoggerEnabled)
            //{
            //    Rts.Utilities.Factory.Logger.Error(ex);
            //}
            if (_logger == null)
            {
                Console.WriteLine(ex);
                return;
            }
            _logger.LogError(ex, ex.Message);
        }
        private void Info(string msg)
        {
            //if (_isFmrLoggerEnabled)
            //{
            //    Rts.Utilities.Factory.Logger.Info(msg);
            //}
            if (_logger == null)
            {
                Console.WriteLine(msg);
                return;
            }
            _logger.LogInformation(msg);
        }
        private async Task InitRabbitMQ()
        {
            try
            {
                _factory = new ConnectionFactory
                {
                    HostName = _host,
                    UserName = _user,
                    Password = _pwd
                };

                if (_port != -1)
                {
                    _factory.Port = _port;
                }

                _connection = await _factory.CreateConnectionAsync();
                _channel = await _connection.CreateChannelAsync();
               // _channel += _channel_ModelShutdown;

                if (_isConsumer)
                {
                    string exchangeName = _topic;
                    string routingKey = _routingKey;
                    string queueName = $"{routingKey}-queue"; // Clear & consistent naming

                    await _channel.ExchangeDeclareAsync(exchangeName, "direct", durable: true);
                    await _channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false, arguments: null);
                    await _channel.QueueBindAsync(queueName, exchangeName, routingKey);

                    _consumer = new AsyncEventingBasicConsumer(_channel);
                    _consumer.ReceivedAsync += _consumer_Received;

                    await _channel.BasicConsumeAsync(queueName, autoAck: false, _consumer);
                }

                _isready = _channel.IsOpen;
            }
            catch (Exception ex)
            {
                Error(ex);
            }
        }

        public void Publish(string message, string routingKey)
        {
            lock (_locker)
            {
                try
                {
                    var body = Encoding.UTF8.GetBytes(message);
                    _channel.QueueDeclareAsync(_topic, true, false, false, null);

                  //  _channel.BasicPublishAsync(_topic, $"{_topic}.{routingKey}", false, null, body);
                }
                catch (Exception ex)
                {
                    Error(ex);
                }
            }
        }

        private async Task _consumer_Received(object sender, BasicDeliverEventArgs e)
        {
            lock (_locker)
            {
                try
                {
                    if (Received != null)
                    {
                        Received(sender, e);
                    }
                }
                catch (Exception ex)
                {
                    Error(ex);
                }
            }
        }

        const int REQUEUWAIT = 5;
        internal void Acknowledge(ulong deliveryTag, bool isSuccessful, bool requeue = true, bool isWrongMessage = false)
        {
            lock (_locker)
            {
                try
                {
                    if (isSuccessful)
                    {
                        if (!isWrongMessage)
                            Info($"Acknowledge: Before BasicAck to {deliveryTag}");
                        else
                            Info($"Acknowledge: BasicAck to {deliveryTag} , item is not valid !!!!");

                        _channel.BasicAckAsync(deliveryTag, false);

                        Info($"Acknowledge: after BasicAck to {deliveryTag}");

                    }
                    else
                    {
                        Info($"Acknowledge: BasicReject to {deliveryTag}, requeue:{requeue}");
                        _channel.BasicRejectAsync(deliveryTag, requeue);
                        if (requeue)
                        {
                            Thread.Sleep(TimeSpan.FromSeconds(REQUEUWAIT));
                        }
                    }
                }
                catch (Exception ex)
                {
                    Error(ex);
                }
            }
        }

        bool _alreadyShotdown = false;
        readonly static object _locker = new object();
        private void _channel_ModelShutdown(object sender, ShutdownEventArgs e)
        {
            Error($"_channel_ModelShutdown: sender:{sender},Cause:{e.Cause}, ClassId:{e.ClassId}, Initiator:{e.Initiator}, MethodId:{e.MethodId}, ReplyCode:{e.ReplyCode}, ReplyText:{e.ReplyText}");
            lock (_locker)
            {
                try
                {
                    if (_alreadyShotdown)
                    {
                        return;
                    }
                    else
                    {
                        _alreadyShotdown = true;
                    }
                    if (ModelShutdown != null)
                    {
                        ModelShutdown(sender, e);
                    }
                }
                catch (Exception ex)
                {
                    Error(ex);
                }
            }
        }

        public void CloseRabbitMQ()
        {
            try
            {
                if (_isConsumer && _consumer != null)
                {
                    _consumer.ReceivedAsync -= _consumer_Received;
                    _consumer = null;
                }
                if (_channel != null)
                {
                    //_channel.ModelShutdown -= _channel_ModelShutdown;
                    try
                    {
                        _channel.CloseAsync();
                    }
                    catch { }
                    try
                    {
                        _channel.Dispose();
                    }
                    catch { }
                    _channel = null;
                }
                if (_connection != null)
                {
                    try
                    {
                        _connection.CloseAsync();
                    }
                    catch { }
                    try
                    {
                        _connection.Dispose();
                    }
                    catch { }
                    _connection = null;
                }
                if (_factory != null)
                {
                    _factory = null;
                }
            }
            catch (Exception ex)
            {
                Error(ex);
            }
        }
    }

}
