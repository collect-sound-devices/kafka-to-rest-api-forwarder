using System.Net;
using System.Text.Json.Nodes;
using Confluent.Kafka;
using KafkaToRestApiForwarder.Contracts;
using KafkaToRestApiForwarder.RestApi;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;

namespace KafkaToRestApiForwarder.Tests;

public class RestApiForwarderTests
{
    private const string ApiBaseUrl = "http://api.test/api/AudioDevices";

    private RecordingHandler _handler = null!;
    private RestApiForwarder _sut = null!;

    [SetUp]
    public void SetUp()
    {
        _handler = new RecordingHandler();

        var httpClientFactory = Substitute.For<IHttpClientFactory>();
        httpClientFactory.CreateClient(Arg.Any<string>())
            .Returns(_ => new HttpClient(_handler, disposeHandler: false));

        var codespaceAwaker = new GitHubCodespaceAwaker(
            Options.Create(new GitHubCodespaceSettings()),
            httpClientFactory,
            Substitute.For<ILogger<GitHubCodespaceAwaker>>());

        _sut = new RestApiForwarder(
            Options.Create(new ApiBaseUrlSettings { Target = "Local", Local = ApiBaseUrl }),
            codespaceAwaker,
            httpClientFactory,
            Substitute.For<ILogger<RestApiForwarder>>());
    }

    [TearDown]
    public void TearDown() => _handler.Dispose();

    [Test]
    public async Task ForwardAsync_WhenMethodIsPut_SendsPutWithPayloadToBaseUrlPlusSuffix()
    {
        var result = await _sut.ForwardAsync(CreateMessage("PUT", "/device-1"), CancellationToken.None);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(result.Success, Is.True);
            Assert.That(_handler.Requests, Has.Count.EqualTo(1));
            Assert.That(_handler.Requests[0].Method, Is.EqualTo(HttpMethod.Put));
            Assert.That(_handler.Requests[0].Uri, Is.EqualTo(new Uri(ApiBaseUrl + "/device-1")));
            Assert.That(JsonNode.Parse(_handler.Requests[0].Body)?["name"]?.GetValue<string>(), Is.EqualTo("Test Device"));
        }
    }

    [Test]
    public async Task ForwardAsync_WhenMethodIsPost_SendsPost()
    {
        var result = await _sut.ForwardAsync(CreateMessage("POST", "/manual"), CancellationToken.None);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(result.Success, Is.True);
            Assert.That(_handler.Requests.Single().Method, Is.EqualTo(HttpMethod.Post));
        }
    }

    [Test]
    public async Task ForwardAsync_WhenApiReturns500_ReturnsFailureWithStatus()
    {
        _handler.StatusCode = HttpStatusCode.InternalServerError;

        var result = await _sut.ForwardAsync(CreateMessage("POST", "/manual"), CancellationToken.None);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(result.Success, Is.False);
            Assert.That(result.ErrorReason, Does.Contain("500"));
        }
    }

    [Test]
    public async Task ForwardAsync_WhenUrlSuffixIsNull_ReturnsFailureWithoutHttpCall()
    {
        var result = await _sut.ForwardAsync(CreateMessage("POST", null), CancellationToken.None);

        using (Assert.EnterMultipleScope())
        {
            Assert.That(result.Success, Is.False);
            Assert.That(_handler.Requests, Is.Empty);
        }
    }

    private static ForwardingMessage CreateMessage(string httpMethod, string? urlSuffix) =>
        new(httpMethod,
            urlSuffix,
            DeviceEventType.Discovered,
            new DateTime(2026, 5, 26, 10, 0, 0, DateTimeKind.Utc),
            new JsonObject { ["name"] = "Test Device" },
            new ConsumeResult<string, string>());

    private sealed record RecordedRequest(HttpMethod Method, Uri? Uri, string Body);

    private sealed class RecordingHandler : HttpMessageHandler
    {
        public HttpStatusCode StatusCode { get; set; } = HttpStatusCode.OK;
        public List<RecordedRequest> Requests { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            var body = request.Content == null
                ? string.Empty
                : await request.Content.ReadAsStringAsync(cancellationToken);
            Requests.Add(new RecordedRequest(request.Method, request.RequestUri, body));
            return new HttpResponseMessage(StatusCode);
        }
    }
}
