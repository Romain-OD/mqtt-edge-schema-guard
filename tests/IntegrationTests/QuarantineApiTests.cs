using IntegrationTests.Infrastructure;

namespace IntegrationTests;

[Collection(EdgeAppCollection.Name)]
public sealed class QuarantineApiTests(EdgeAppFixture fixture)
{
    [Fact]
    public async Task List_with_take_zero_returns_validation_problem()
    {
        using var response = await fixture.Inspector.GetAsync(new Uri("/api/quarantine?take=0", UriKind.Relative));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        Assert.Contains("\"take\"", await response.Content.ReadAsStringAsync(), StringComparison.Ordinal);
    }
}
