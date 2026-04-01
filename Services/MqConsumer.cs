using System.Collections;
using System.Threading;
using System.Threading.Tasks;
using IBM.WMQ;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Meridian.SwiftGateway.Services;

public class MqConsumer : BackgroundService
{
    private readonly ILogger<MqConsumer> _logger;
    private readonly StatusPublisher _statusPublisher;
    private readonly string _host;
    private readonly int _port;
    private readonly string _queueManager;
    private readonly string _channel;
    private readonly string _user;
    private readonly string _password;

    public MqConsumer(ILogger<MqConsumer> logger, StatusPublisher statusPublisher, IConfiguration config)
    {
        _logger = logger;
        _statusPublisher = statusPublisher;
        _host = config["MQ_HOST"] ?? "localhost";
        _port = int.Parse(config["MQ_PORT"] ?? "1414");
        _queueManager = config["MQ_QUEUE_MANAGER"] ?? "QM_SETTLE";
        _channel = config["MQ_CHANNEL"] ?? "DEV.APP.SVRCONN";
        _user = config["MQ_USER"] ?? "app";
        _password = config["MQ_PASSWORD"] ?? "passw0rd";
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();

        var props = new Hashtable
        {
            { MQC.HOST_NAME_PROPERTY, _host },
            { MQC.PORT_PROPERTY, _port },
            { MQC.CHANNEL_PROPERTY, _channel },
            { MQC.USER_ID_PROPERTY, _user },
            { MQC.PASSWORD_PROPERTY, _password },
            { MQC.TRANSPORT_PROPERTY, MQC.TRANSPORT_MQSERIES_MANAGED }
        };

        MQQueueManager qmgr = null!;
        MQQueue inputQueue = null!;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                qmgr = new MQQueueManager(_queueManager, props);
                inputQueue = qmgr.AccessQueue("SETTLE.INSTR", MQC.MQOO_INPUT_AS_Q_DEF | MQC.MQOO_FAIL_IF_QUIESCING);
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

        _logger.LogInformation("SWIFTGW connected to {QueueManager}, consuming from SETTLE.INSTR", _queueManager);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var msg = new MQMessage();
                inputQueue.Get(msg, gmo);

                var body = msg.ReadString(msg.DataLength);
                _logger.LogInformation("Received settlement instruction: {Body}", body);

                // Format as SWIFT MT542 message (stub)
                var swiftMessage = FormatSwiftMt542(body);
                _logger.LogInformation("Formatted SWIFT MT542: {Ref}", swiftMessage);

                // Publish confirmation status
                _statusPublisher.PublishStatus(qmgr, body, "SENT");
            }
            catch (MQException ex) when (ex.ReasonCode == MQC.MQRC_NO_MSG_AVAILABLE)
            {
                // No message available, continue polling
            }
            catch (MQException ex)
            {
                _logger.LogError(ex, "MQ error: RC={ReasonCode}", ex.ReasonCode);
                await Task.Delay(5000, stoppingToken);
            }
        }

        inputQueue.Close();
        qmgr.Disconnect();
    }

    private static string FormatSwiftMt542(string instructionJson)
    {
        // Stub — real implementation would parse JSON and format SWIFT MT540/MT542
        return $"SWIFT-MT542-{DateTime.UtcNow:yyyyMMddHHmmss}";
    }
}
