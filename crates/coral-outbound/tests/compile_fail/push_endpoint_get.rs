use coral_outbound::{EndpointUrl, PushEndpoint};

fn fetch(url: &EndpointUrl<PushEndpoint>, http: &reqwest::Client) {
    url.get(http);
}

fn main() {}
