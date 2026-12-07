// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use coral_sign_in::RefusalCode;
use roxmltree::Document;

use super::{InclusivePrefixes, canonical_form};
use crate::SIGNATURE;
use crate::response::parsing_options;

/// Parses `xml` with check 2's options. The test's documents are no
/// responses, so the rest of check 2 does not apply.
fn parse(xml: &str) -> Document<'_> {
    Document::parse_with_options(xml, parsing_options()).expect("the test's XML parses")
}

/// The canonical form of the first element named `apex` in `xml`, less the
/// first element named `omitted`, with the prefix list `list`.
fn form(xml: &str, apex: &str, omitted: Option<&str>, list: &str) -> Result<String, RefusalCode> {
    let document = parse(xml);
    let named = |name: &str| {
        document
            .descendants()
            .find(|node| node.tag_name().name() == name)
            .expect("the element is in the test's XML")
    };
    canonical_form(
        named(apex),
        omitted.map(named),
        &InclusivePrefixes::parse(list).expect("a prefix list"),
    )
}

/// Each rule of the exclusive canonical form, without comments, on a small
/// document: `(case, xml, apex, prefix list, form)`.
#[test]
#[expect(clippy::too_many_lines, reason = "one row for each rule")]
fn writes_each_rule() {
    let cases = [
        // Which namespace declarations are written. The Canonical XML 3.3
        // example covers tags and the order of declarations and attributes.
        (
            "a used prefix declared outside the apex, and not an unused one",
            r#"<r xmlns:p="urn:p" xmlns:q="urn:q"><p:a/></r>"#,
            "a",
            "",
            r#"<p:a xmlns:p="urn:p"></p:a>"#,
        ),
        (
            "an attribute's prefix is a use",
            r#"<r xmlns:p="urn:p" xmlns:q="urn:q"><a q:x="1"/></r>"#,
            "a",
            "",
            r#"<a xmlns:q="urn:q" q:x="1"></a>"#,
        ),
        (
            "a prefix used by the element and its attribute is declared once",
            r#"<p:a xmlns:p="urn:p" p:x="1"/>"#,
            "a",
            "",
            r#"<p:a xmlns:p="urn:p" p:x="1"></p:a>"#,
        ),
        (
            "an unprefixed attribute is no use of the default",
            r#"<r xmlns="urn:d"><a><p:b xmlns:p="urn:p" x="1"/></a></r>"#,
            "a",
            "",
            r#"<a xmlns="urn:d"><p:b xmlns:p="urn:p" x="1"></p:b></a>"#,
        ),
        (
            "a prefix is written on the element that uses it",
            r#"<a xmlns:p="urn:p"><p:b/></a>"#,
            "a",
            "",
            r#"<a><p:b xmlns:p="urn:p"></p:b></a>"#,
        ),
        (
            "written once with one value, again with another, and restored after",
            r#"<p:a xmlns:p="urn:1"><p:b xmlns:p="urn:1"/><p:c xmlns:p="urn:2"/><p:d/></p:a>"#,
            "a",
            "",
            r#"<p:a xmlns:p="urn:1"><p:b></p:b><p:c xmlns:p="urn:2"></p:c><p:d></p:d></p:a>"#,
        ),
        (
            "a prefix only inside an attribute value is no use",
            r#"<r xmlns:saml="urn:a" xmlns:xs="urn:xs" xmlns:xsi="urn:xsi"><saml:AttributeValue xsi:type="xs:string">x</saml:AttributeValue></r>"#,
            "AttributeValue",
            "",
            r#"<saml:AttributeValue xmlns:saml="urn:a" xmlns:xsi="urn:xsi" xsi:type="xs:string">x</saml:AttributeValue>"#,
        ),
        (
            "a listed prefix is written where it is in scope",
            r#"<r xmlns:saml="urn:a" xmlns:xs="urn:xs" xmlns:xsi="urn:xsi"><saml:AttributeValue xsi:type="xs:string">x</saml:AttributeValue></r>"#,
            "AttributeValue",
            "xs",
            r#"<saml:AttributeValue xmlns:saml="urn:a" xmlns:xs="urn:xs" xmlns:xsi="urn:xsi" xsi:type="xs:string">x</saml:AttributeValue>"#,
        ),
        (
            "a listed prefix is written once, on the apex",
            r#"<r xmlns:q="urn:q"><a><b/></a></r>"#,
            "a",
            "q",
            r#"<a xmlns:q="urn:q"><b></b></a>"#,
        ),
        (
            "a listed prefix declared again below with another value",
            r#"<r xmlns:q="urn:1"><a><b xmlns:q="urn:2"/></a></r>"#,
            "a",
            "q",
            r#"<a xmlns:q="urn:1"><b xmlns:q="urn:2"></b></a>"#,
        ),
        (
            "a listed prefix that is not in scope writes nothing",
            "<a/>",
            "a",
            " q #default ",
            "<a></a>",
        ),
        (
            "two prefixes of one namespace each keep their own",
            r#"<r xmlns="urn:x" xmlns:p="urn:x"><a q:z="1" p:y="2" xmlns:q="urn:x"><p:b/><b/></a></r>"#,
            "a",
            "",
            r#"<a xmlns="urn:x" xmlns:p="urn:x" xmlns:q="urn:x" p:y="2" q:z="1"><p:b></p:b><b></b></a>"#,
        ),
        // The default namespace.
        (
            "the default once, none on a prefixed element, and `xmlns=\"\"` where it ends",
            r#"<a xmlns="urn:d"><b/><p:c xmlns:p="urn:p"><d xmlns=""/></p:c></a>"#,
            "a",
            "",
            r#"<a xmlns="urn:d"><b></b><p:c xmlns:p="urn:p"><d xmlns=""></d></p:c></a>"#,
        ),
        (
            "a default declared outside the apex is written where it is used",
            r#"<r xmlns="urn:d"><p:a xmlns:p="urn:p"><b/></p:a></r>"#,
            "a",
            "",
            r#"<p:a xmlns:p="urn:p"><b xmlns="urn:d"></b></p:a>"#,
        ),
        (
            "no `xmlns=\"\"` when no output ancestor wrote a default",
            r#"<r xmlns="urn:d"><a xmlns=""><b/></a></r>"#,
            "a",
            "",
            "<a><b></b></a>",
        ),
        (
            "`#default` writes the default on a prefixed apex",
            r#"<r xmlns="urn:d" xmlns:p="urn:p"><p:a/></r>"#,
            "a",
            "#default",
            r#"<p:a xmlns="urn:d" xmlns:p="urn:p"></p:a>"#,
        ),
        (
            "`#default` ends the default on a prefixed element",
            r#"<r xmlns="urn:d"><a><p:b xmlns:p="urn:p" xmlns=""><c/></p:b></a></r>"#,
            "a",
            "#default",
            r#"<a xmlns="urn:d"><p:b xmlns="" xmlns:p="urn:p"><c></c></p:b></a>"#,
        ),
        // Namespaces that are never written do not change the form.
        (
            "an unused relative namespace",
            r#"<a xmlns:p="rel"/>"#,
            "a",
            "",
            "<a></a>",
        ),
        (
            "a scheme of letters, digits, `+`, `-` and `.`",
            r#"<p:a xmlns:p="a+b-c.d:x"/>"#,
            "a",
            "",
            r#"<p:a xmlns:p="a+b-c.d:x"></p:a>"#,
        ),
        // Attributes.
        (
            "an `xml:` attribute sorts by its namespace, and is never declared",
            r#"<a xml:lang="en" z:c="2" xmlns:z="urn:z"/>"#,
            "a",
            "",
            r#"<a xmlns:z="urn:z" xml:lang="en" z:c="2"></a>"#,
        ),
        (
            "an attribute's value escaped",
            "<a v='&amp;&lt;&gt;\"&apos;&#9;&#10;&#13;' w='x\ty\r\nz'/>",
            "a",
            "",
            r#"<a v="&amp;&lt;>&quot;'&#x9;&#xA;&#xD;" w="x y z"></a>"#,
        ),
        (
            "a namespace's value escaped",
            r#"<p:a xmlns:p="urn:a&amp;b"/>"#,
            "a",
            "",
            r#"<p:a xmlns:p="urn:a&amp;b"></p:a>"#,
        ),
        // Content.
        (
            "text escaped",
            "<a>&amp;&lt;&gt;>\"'&#13;</a>",
            "a",
            "",
            "<a>&amp;&lt;&gt;&gt;\"'&#xD;</a>",
        ),
        (
            "line ends, CDATA and references in text",
            "<a>x\r\ny\rz<![CDATA[<&>]]>&#x41;</a>",
            "a",
            "",
            "<a>x\ny\nz&lt;&amp;&gt;A</a>",
        ),
        (
            "processing instructions with and without data",
            "<a><?t  data ?><?u?></a>",
            "a",
            "",
            "<a><?t data ?><?u?></a>",
        ),
        (
            "line ends in a processing instruction",
            "<a><?t x\r\ny\rz?></a>",
            "a",
            "",
            "<a><?t x\ny\nz?></a>",
        ),
        (
            "a comment is dropped and the text beside it joins",
            "<a>ad<!-- x -->min<!---->@example.test</a>",
            "a",
            "",
            "<a>admin@example.test</a>",
        ),
    ];
    for (case, xml, apex, list, expected) in cases {
        assert_eq!(
            form(xml, apex, None, list).as_deref(),
            Ok(expected),
            "{case}"
        );
    }
}

/// The form fails where it would write a relative namespace URI, a prefix
/// bound to no namespace, one prefix with two values on one element, or a
/// name with an empty prefix.
#[test]
fn fails_on_a_namespace_it_cannot_write() {
    let cases = [
        ("a used relative prefix", r#"<p:a xmlns:p="rel/path"/>"#, ""),
        ("a used relative default", r#"<a xmlns="rel"/>"#, ""),
        (
            "a scheme that starts with a digit",
            r#"<p:a xmlns:p="1a:b"/>"#,
            "",
        ),
        ("a listed relative prefix", r#"<a xmlns:p="rel"/>"#, "p"),
        ("a listed empty prefix", r#"<a xmlns:p=""/>"#, "p"),
        (
            "a listed default given two values",
            r#"<a xmlns="urn:1" xmlns="urn:2"/>"#,
            "#default",
        ),
        ("an element with an empty prefix", "<:a/>", ""),
        ("an attribute with an empty prefix", r#"<a :b="1"/>"#, ""),
    ];
    for (case, xml, list) in cases {
        assert_eq!(form(xml, "a", None, list), Err(SIGNATURE), "{case}");
    }
}

/// A prefix list holds at most 256 tokens, each `#default` or a prefix
/// with no `:` that is not `xml` or `xmlns`.
#[test]
fn reads_a_prefix_list() {
    let prefixes = |count: usize| {
        (0..count)
            .map(|index| format!("p{index}"))
            .collect::<Vec<_>>()
            .join(" ")
    };
    let cases = [
        ("empty", String::new(), true),
        (
            "prefixes and the default",
            " xs  #default\tsaml ".to_owned(),
            true,
        ),
        ("256 prefixes", prefixes(256), true),
        ("257 prefixes", prefixes(257), false),
        ("a name with `:`", "xs saml:xs".to_owned(), false),
        ("a token that begins with `#`", "#other".to_owned(), false),
        ("`xml`", "xml".to_owned(), false),
        ("`xmlns`", "xmlns".to_owned(), false),
    ];
    for (case, list, read) in cases {
        assert_eq!(InclusivePrefixes::parse(&list).is_some(), read, "{case}");
    }
}

/// A form of 1 MiB is written, and a longer one fails, whether its text or
/// a start tag passes the size.
#[test]
fn fails_past_one_mebibyte() {
    const MAX: usize = 1024 * 1024;
    // `<a>`, the text, and `</a>`: 7 bytes beside the text.
    let text = |length: usize| format!("<a>{}</a>", "x".repeat(length));
    let tag = |length: usize| format!("<a v=\"{}\"/>", "x".repeat(length));
    let cases = [
        ("text, at the size", text(MAX - 7), true),
        ("text, a byte over", text(MAX - 6), false),
        ("a start tag, at the size", tag(MAX - 12), true),
        ("a start tag, a byte over", tag(MAX - 11), false),
    ];
    for (case, xml, written) in cases {
        let form = form(&xml, "a", None, "");
        assert_eq!(
            form.as_ref().map(String::len),
            if written { Ok(MAX) } else { Err(&SIGNATURE) },
            "{case}"
        );
    }
}

/// The examples of the recommendations, and the node the form leaves out:
/// `(case, xml, apex, omitted, form)`. An example that needs a DTD keeps
/// only its parts without one, since check 2 refuses a DTD.
///
/// - Exclusive XML Canonicalization 1.0 (W3C Recommendation, 18 July 2002,
///   <https://www.w3.org/TR/xml-exc-c14n/>), sections 2.1 and 2.2, with its
///   erratum E01 (`xml:space="preserve"`). Line wrapping is removed from the
///   forms the recommendation shows.
/// - Canonical XML 1.0 (W3C Recommendation, 15 March 2001,
///   <https://www.w3.org/TR/xml-c14n10/>), sections 3.2, 3.3, 3.4 and 3.6.
#[test]
#[expect(clippy::too_many_lines, reason = "one row for each example")]
fn writes_the_examples() {
    let elem1 = "<n1:elem1 xmlns:n1=\"http://b.example\">\n    content\n</n1:elem1>";
    let elem2 = "<n1:elem2 xmlns:n1=\"http://example.net\"\n             xml:lang=\"en\">\n      <n3:stuff xmlns:n3=\"ftp://example.org\"/>\n   </n1:elem2>";
    let elem2_form = "<n1:elem2 xmlns:n1=\"http://example.net\" xml:lang=\"en\">\n      <n3:stuff xmlns:n3=\"ftp://example.org\"></n3:stuff>\n   </n1:elem2>";
    let whitespace = "<doc>\n   <clean>   </clean>\n   <dirty>   A   B   </dirty>\n   <mixed>\n      A\n      <clean>   </clean>\n      B\n      <dirty>   A   B   </dirty>\n      C\n   </mixed>\n</doc>";
    let cases = [
        // Exclusive 2.1: the namespace of an enveloping element does not
        // reach the form.
        ("exclusive 2.1, alone", elem1.to_owned(), "elem1", None, elem1),
        (
            "exclusive 2.1, enveloped",
            format!("<n0:pdu xmlns:n0=\"http://a.example\">\n{elem1}\n</n0:pdu>"),
            "elem1",
            None,
            elem1,
        ),
        // Exclusive 2.2: `elem2` gives the same form in both envelopes.
        (
            "exclusive 2.2, first envelope",
            format!(
                "<n0:local xmlns:n0=\"foo:bar\"\n          xmlns:n3=\"ftp://example.org\">\n   {elem2}\n</n0:local>"
            ),
            "elem2",
            None,
            elem2_form,
        ),
        (
            "exclusive 2.2, second envelope",
            format!(
                "<n2:pdu xmlns:n1=\"http://example.com\"\n        xmlns:n2=\"http://foo.example\"\n        xml:lang=\"fr\"\n        xml:space=\"preserve\">\n   {elem2}\n</n2:pdu>"
            ),
            "elem2",
            None,
            elem2_form,
        ),
        // Canonical XML 3.2: all whitespace in content is kept.
        (
            "canonical 3.2, whitespace in content",
            whitespace.to_owned(),
            "doc",
            None,
            whitespace,
        ),
        // Canonical XML 3.3, without its DTD, so `e9` gets no default
        // attribute. The exclusive form also leaves out the unused
        // `xmlns:a` of `e6` and `e9`.
        (
            "canonical 3.3, start and end tags",
            "<doc>
   <e1   />
   <e2   ></e2>
   <e3   name = \"elem3\"   id=\"elem3\"   />
   <e4   name=\"elem4\"   id=\"elem4\"   ></e4>
   <e5 a:attr=\"out\" b:attr=\"sorted\" attr2=\"all\" attr=\"I'm\"
      xmlns:b=\"http://www.ietf.org\"
      xmlns:a=\"http://www.w3.org\"
      xmlns=\"http://example.org\"/>
   <e6 xmlns=\"\" xmlns:a=\"http://www.w3.org\">
      <e7 xmlns=\"http://www.ietf.org\">
         <e8 xmlns=\"\" xmlns:a=\"http://www.w3.org\">
            <e9 xmlns=\"\" xmlns:a=\"http://www.ietf.org\"/>
         </e8>
      </e7>
   </e6>
</doc>"
                .to_owned(),
            "doc",
            None,
            "<doc>
   <e1></e1>
   <e2></e2>
   <e3 id=\"elem3\" name=\"elem3\"></e3>
   <e4 id=\"elem4\" name=\"elem4\"></e4>
   <e5 xmlns=\"http://example.org\" xmlns:a=\"http://www.w3.org\" xmlns:b=\"http://www.ietf.org\" attr=\"I'm\" attr2=\"all\" b:attr=\"sorted\" a:attr=\"out\"></e5>
   <e6>
      <e7 xmlns=\"http://www.ietf.org\">
         <e8 xmlns=\"\">
            <e9></e9>
         </e8>
      </e7>
   </e6>
</doc>",
        ),
        // Canonical XML 3.4, without its DTD: the lines whose attributes
        // need no declared type.
        (
            "canonical 3.4, character references",
            "<doc>
   <text>First line&#x0d;&#10;Second line</text>
   <value>&#x32;</value>
   <compute><![CDATA[value>\"0\" && value<\"10\" ?\"valid\":\"error\"]]></compute>
   <compute expr='value>\"0\" &amp;&amp; value&lt;\"10\" ?\"valid\":\"error\"'>valid</compute>
   <norm attr=' &apos;   &#x20;&#13;&#xa;&#9;   &apos; '/>
</doc>"
                .to_owned(),
            "doc",
            None,
            "<doc>
   <text>First line&#xD;
Second line</text>
   <value>2</value>
   <compute>value&gt;\"0\" &amp;&amp; value&lt;\"10\" ?\"valid\":\"error\"</compute>
   <compute expr=\"value>&quot;0&quot; &amp;&amp; value&lt;&quot;10&quot; ?&quot;valid&quot;:&quot;error&quot;\">valid</compute>
   <norm attr=\" '    &#xD;&#xA;&#x9;   ' \"></norm>
</doc>",
        ),
        // Canonical XML 3.6: the form is UTF-8. The example's input also
        // declares ISO-8859-1. Coral reads a response as UTF-8, so this row
        // keeps only its element, `<doc>&#169;</doc>`. The form writes the
        // character the reference names, as the bytes C2 A9.
        (
            "canonical 3.6, UTF-8",
            "<doc>&#169;</doc>".to_owned(),
            "doc",
            None,
            "<doc>\u{a9}</doc>",
        ),
        // The form leaves out the one node it is given and all it holds,
        // and nothing else.
        (
            "the signature it is given, and not another",
            r#"<a xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><b/><ds:Signature><ds:SignedInfo/></ds:Signature><c><ds:Signature/></c></a>"#
                .to_owned(),
            "a",
            Some("Signature"),
            r#"<a><b></b><c><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"></ds:Signature></c></a>"#,
        ),
        (
            "the signature as the last child",
            "<a><b/><Signature><c/></Signature></a>".to_owned(),
            "a",
            Some("Signature"),
            "<a><b></b></a>",
        ),
    ];
    for (case, xml, apex, omitted, expected) in cases {
        assert_eq!(
            form(&xml, apex, omitted, "").as_deref(),
            Ok(expected),
            "{case}"
        );
    }
}

/// The form of a document nested far deeper than a response can be,
/// computed on a thread with a small stack: the form walks the tree
/// without recursion.
#[test]
fn writes_a_deep_document_on_a_small_stack() {
    const DEPTH: usize = 100_000;
    let xml = format!("{}{}", "<a>".repeat(DEPTH), "</a>".repeat(DEPTH));
    let document = parse(&xml);
    let form = std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(64 * 1024)
            .spawn_scoped(scope, || {
                canonical_form(document.root_element(), None, &InclusivePrefixes::default())
            })
            .expect("a thread")
            .join()
            .expect("the form does not overflow the stack")
    });
    assert_eq!(form.as_deref(), Ok(xml.as_str()));
}
