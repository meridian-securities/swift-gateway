using IBM.WMQ;
using Microsoft.Extensions.Logging;

namespace Meridian.SwiftGateway.Services;

public class StatusPublisher
{
    private readonly ILogger<StatusPublisher> _logger;

    public StatusPublisher(ILogger<StatusPublisher> logger)
    {
        _logger = logger;
    }

    public void PublishStatus(MQQueueManager qmgr, string instructionJson, string status)
    {
        try
        {
            var statusTopic = qmgr.AccessTopic("SETTLE.STATUS", "SETTLE/STATUS",
                MQC.MQTOPIC_OPEN_AS_PUBLICATION, MQC.MQOO_OUTPUT);

            var statusJson = $"{{\"status\":\"{status}\",\"timestamp\":\"{DateTime.UtcNow:O}\"}}";
            var statusMsg = new MQMessage();
            statusMsg.WriteString(statusJson);

            var pmo = new MQPutMessageOptions();
            statusTopic.Put(statusMsg, pmo);

            _logger.LogInformation("Published status={Status} to SETTLE.STATUS topic", status);

            statusTopic.Close();
        }
        catch (MQException ex)
        {
            _logger.LogError(ex, "Failed to publish status to SETTLE.STATUS: RC={ReasonCode}", ex.ReasonCode);
        }
    }
}
