using System.Collections;
using System.Threading;
using System.Threading.Tasks;
using IBM.WMQ;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Meridian.SwiftGateway.Services;

public class SsiSubscriber : BackgroundService
{
    private readonly ILogger<SsiSubscriber> _logger;
    private readonly IConfiguration _config;

    public SsiSubscriber(ILogger<SsiSubscriber> logger, IConfiguration config)
    {
        _logger = logger;
        _config = config;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();

        // SSI reference data is on QM_REFDATA, received via subscription
        var props = new Hashtable
        {
            { MQC.HOST_NAME_PROPERTY, _config["MQ_HOST"] ?? "localhost" },
            { MQC.PORT_PROPERTY, int.Parse(_config["MQ_PORT"] ?? "1414") },
            { MQC.CHANNEL_PROPERTY, _config["MQ_CHANNEL"] ?? "DEV.APP.SVRCONN" },
            { MQC.USER_ID_PROPERTY, _config["MQ_USER"] ?? "app" },
            { MQC.PASSWORD_PROPERTY, _config["MQ_PASSWORD"] ?? "passw0rd" },
            { MQC.TRANSPORT_PROPERTY, MQC.TRANSPORT_MQSERIES_MANAGED }
        };

        MQQueueManager qmgr = null!;
        MQTopic ssiTopic = null!;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                qmgr = new MQQueueManager(_config["MQ_QUEUE_MANAGER"] ?? "QM_SETTLE", props);
                ssiTopic = qmgr.AccessTopic("REFDATA.SSI", "REFDATA/SSI",
                    MQC.MQTOPIC_OPEN_AS_SUBSCRIPTION, MQC.MQSO_CREATE | MQC.MQSO_RESUME | MQC.MQSO_DURABLE);
                break;
            }
            catch (MQException ex)
            {
                _logger.LogWarning("Waiting for MQ (RC={ReasonCode}), retrying in 5s...", ex.ReasonCode);
                await Task.Delay(5000, stoppingToken);
            }
        }

        var gmo = new MQGetMessageOptions
        {
            Options = MQC.MQGMO_WAIT | MQC.MQGMO_FAIL_IF_QUIESCING,
            WaitInterval = 5000
        };

        _logger.LogInformation("Subscribed to REFDATA.SSI for SSI updates");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var msg = new MQMessage();
                ssiTopic.Get(msg, gmo);
                var body = msg.ReadString(msg.DataLength);
                _logger.LogInformation("Received SSI update: {Body}", body);
            }
            catch (MQException ex) when (ex.ReasonCode == MQC.MQRC_NO_MSG_AVAILABLE)
            {
                // No message, continue
            }
            catch (MQException ex)
            {
                _logger.LogError(ex, "Error reading SSI topic: RC={ReasonCode}", ex.ReasonCode);
                await Task.Delay(5000, stoppingToken);
            }
        }
    }
}
