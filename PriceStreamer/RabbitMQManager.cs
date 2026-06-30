using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System;

namespace PriceStreamer
{
    public class RabbitMQManager
    {
        bool _isready;
        public bool IsReady => _isready;

        public event EventHandler<BasicDeliverEventArgs> Received;
        public event EventHandler<ShutdownEventArgs> ModelShutdown;

        RabbitMQ _listenr;
        RabbitMQ _publisher;
        ILogger _logger;
        bool _isFmrLoggerEnabled;
        public RabbitMQManager(bool isFmrLoggerEnabled, ILogger logger, string host, string user, string pwd, string topicGetalerts, string topicPublishAlerts, string routingKey)
        {
            _isFmrLoggerEnabled = isFmrLoggerEnabled;
            _logger = logger;
            try
            {
                _listenr = new RabbitMQ(isFmrLoggerEnabled, _logger, host, user, pwd, topicGetalerts, routingKey, true);
                _listenr.Received += _listenr_Received;
                _listenr.ModelShutdown += _listenr_ModelShutdown;

                _publisher = new RabbitMQ(isFmrLoggerEnabled, _logger, host, user, pwd, topicPublishAlerts, routingKey);
                _publisher.ModelShutdown += _publisher_ModelShutdown;

                _isready = _listenr.IsReady && _publisher.IsReady;

                _logger.LogInformation($"RabbitMQManager, _isReady:{_isready}");
            }
            catch (Exception ex)
            {
                Error(ex);
            }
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

        private void _listenr_Received(object sender, BasicDeliverEventArgs e)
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

        private void _publisher_ModelShutdown(object sender, ShutdownEventArgs e)
        {
            try
            {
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

        private void _listenr_ModelShutdown(object sender, ShutdownEventArgs e)
        {
            try
            {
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

        public void Publish(string message, string routingKey)
        {
            try
            {
                _publisher.Publish(message, routingKey);
            }
            catch (Exception ex)
            {
                Error(ex);
                throw ex;
            }
        }

        public void Acknowledge(ulong deliveryTag, bool isSuccessful, bool requeue = true, bool isWrongMessage = false)
        {
            try
            {
                _listenr.Acknowledge(deliveryTag, isSuccessful, requeue, isWrongMessage);
            }
            catch (Exception ex)
            {
                Error(ex);
            }
        }

        public void CloseRabbitMQ()
        {
            try
            {
                if (_listenr != null)
                {
                    _listenr.Received -= _listenr_Received;
                    _listenr.ModelShutdown -= _listenr_ModelShutdown;
                    _listenr.CloseRabbitMQ();
                    _listenr = null;
                }
                if (_publisher != null)
                {
                    _publisher.ModelShutdown -= _publisher_ModelShutdown;
                    _publisher.CloseRabbitMQ();
                    _publisher = null;
                }
            }
            catch (Exception ex)
            {
                Error(ex);
            }
        }
    }
}
