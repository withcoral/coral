use coral_outbound::{EndpointUrl, PushEndpoint};

fn send(url: &EndpointUrl<PushEndpoint>, http: &reqwest::Client) {
    url.post(http);
}

fn main() {}
