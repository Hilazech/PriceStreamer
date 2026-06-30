using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Runtime.Intrinsics.X86;
using System.Text;
using System.Threading.Tasks;

namespace PriceStreamer
{
    public class observerService
    {
        public async void Subscribe()
        {
            try
            {
                string stockId = "CLPS_537_GOOG";
                ulong deliveryTag = 123456;
                await SubscribeBno(stockId, deliveryTag).ConfigureAwait(false);
                //Task.Run(async () =>
                //{

                //    await SubscribeBno(stockId, deliveryTag).ConfigureAwait(false);
                //    //if (!_bnosToSubscribeList.Contains(deserializedMessage.stockId))
                //    //{
                //    //    _bnosToSubscribeList.Add(deserializedMessage.stockId);
                //    //    await SubscribeBno(deserializedMessage.stockId, deliveryTag).ConfigureAwait(false);
                //    //}
                //    //else
                //    //{
                //    //    Info($"AtlasService: _rabbitManager_Received,{deserializedMessage.stockId} allready exists in _bnosToSubscribeList");
                //    //    _rabbitManager.Acknowledge(deliveryTag, true);
                //    //}
                //});
            }catch(Exception ex)
            {
                Console.WriteLine($"Error in Subscribe: {ex.Message}");
            }
        }

        public async Task SubscribeBno(string bnoKey, ulong? deliveryTag = null)
        {
            Fmr.FrgnMarket.Adapter.IConnector _connector = Fmr.FrgnMarket.Adapter.ConnectorFactory.Create();
            try
            {
                const string FRN_CLPS_KEY = "CLPS_";
                if (bnoKey.StartsWith(FRN_CLPS_KEY))
                {
                    var providerID = bnoKey.Substring(FRN_CLPS_KEY.Length);
                    Console.WriteLine($"AtlasService: Before SubscribeBno: bnoKey:{bnoKey}, providerID:{providerID}, _connector.IsConnected : {_connector.IsConnected}");

                    //  Convert legacy async to task-based
                    var isSubscribeSuccess = await Task.Factory.FromAsync<string, bool>(_connector.BeginSubscribeAsync, _connector.EndSubscribeAsync, providerID, null).ConfigureAwait(false);
                    // var isSubscribeSuccess = await SubscribeAsync(_connector, providerID).ConfigureAwait(false);

                    Console.WriteLine($"AtlasService: After SubscribeBno: bnoKey:{bnoKey}, providerID:{providerID}, status:{isSubscribeSuccess}, _connector.IsConnected : {_connector.IsConnected}");

                    if (isSubscribeSuccess)
                    {
                        // Snapshot logic can be converted similarly if needed
                    }
                    else
                    {
                        // Handle failure as before
                    }
                }
                else
                {
                    Console.WriteLine($"AtlasService: SubscribeBno: bnoKey:{bnoKey}, bnokey isn't valid");
                }
            }
            catch (Exception ex)
            {
                // Error handling
            }
        }

        private Task<bool> SubscribeAsync(Fmr.FrgnMarket.Adapter.IConnector connector, string providerID)
        {
            var tcs = new TaskCompletionSource<bool>();

            try
            {
                connector.BeginSubscribeAsync(providerID, ar =>
                {
                    try
                    {
                        bool result = connector.EndSubscribeAsync(ar);
                        tcs.SetResult(result);
                    }
                    catch (Exception ex)
                    {
                        tcs.SetException(ex);
                    }
                }, null);
            }
            catch (Exception ex)
            {
                tcs.SetException(ex);
            }

            return tcs.Task;
        }

        //private bool InitRabbitMQ()
        //{
        //    try
        //    {
        //        _rabbitManager = new RabbitMQManager(_isFmrLoggerEnabled, _logger, _rabbitHost, _rabbitUser, _rabbitPassword, _topicGetAlerts, _topicPublishAlerts, _routingKey);
        //        _rabbitManager.Received += _rabbitManager_Received;
        //        _rabbitManager.ModelShutdown += _rabbitManager_ModelShutdown;
        //        IsRabbitMqReady = _rabbitManager.IsReady;

        //        Info($"InitRabbitMQ, _israbbitready:{IsRabbitMqReady}");

        //        return IsRabbitMqReady;
        //    }
        //    catch (Exception ex)
        //    {
        //        Error(ex);
        //        return false;
        //    }
        //}

    }
}
