// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use roxmltree::{Document, ParsingOptions};

use super::{InclusivePrefixes, canonical_form};

const SIGNATURE: &str = "saml_signature";

/// Parses `xml` as check 2 does, with no DTD.
fn parse(xml: &str) -> Document<'_> {
    let options = ParsingOptions {
        allow_dtd: false,
        ..ParsingOptions::default()
    };
    Document::parse_with_options(xml, options).expect("the test's XML parses")
}

/// The canonical form of the first element named `apex` in `xml`, less the
/// first element named `omitted`, with the prefix list `list`.
fn form(xml: &str, apex: &str, omitted: Option<&str>, list: &str) -> Result<String, &'static str> {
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
        &InclusivePrefixes::parse(list),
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
            "a listed prefix or token that is not in scope writes nothing",
            "<a/>",
            "a",
            " q #default xml xmlns a:b #other ",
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

/// The form leaves out the one node it is given and all it holds, and
/// nothing else.
#[test]
fn leaves_out_the_signature_it_is_given() {
    let xml = r#"<a xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><b/><ds:Signature><ds:SignedInfo/></ds:Signature><c><ds:Signature/></c></a>"#;
    assert_eq!(
        form(xml, "a", Some("Signature"), "").as_deref(),
        Ok(
            r#"<a><b></b><c><ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"></ds:Signature></c></a>"#
        )
    );
    let last = "<a><b/><Signature><c/></Signature></a>";
    assert_eq!(
        form(last, "a", Some("Signature"), "").as_deref(),
        Ok("<a><b></b></a>")
    );
}

/// The form fails where it would write a namespace that Canonical XML
/// cannot: a relative namespace URI, or a prefix bound to no namespace.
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
    ];
    for (case, xml, list) in cases {
        assert_eq!(form(xml, "a", None, list), Err(SIGNATURE), "{case}");
    }
}

/// Exclusive XML Canonicalization 1.0, section 2.1 (W3C Recommendation,
/// 18 July 2002, <https://www.w3.org/TR/xml-exc-c14n/>): the namespace of
/// an enveloping element does not reach the form.
#[test]
fn writes_the_exclusive_example_of_one_envelope() {
    let alone = "<n1:elem1 xmlns:n1=\"http://b.example\">\n    content\n</n1:elem1>";
    let enveloped = "<n0:pdu xmlns:n0=\"http://a.example\">\n<n1:elem1 xmlns:n1=\"http://b.example\">\n    content\n</n1:elem1>\n</n0:pdu>";
    assert_eq!(form(alone, "elem1", None, "").as_deref(), Ok(alone));
    assert_eq!(form(enveloped, "elem1", None, "").as_deref(), Ok(alone));
}

/// Exclusive XML Canonicalization 1.0, section 2.2, with its erratum E01
/// (`xml:space="preserve"`): `elem2` gives the same form in both
/// envelopes, the one the recommendation shows without its line wrapping.
#[test]
fn writes_the_exclusive_example_of_two_envelopes() {
    let elem2 = "<n1:elem2 xmlns:n1=\"http://example.net\"\n             xml:lang=\"en\">\n      <n3:stuff xmlns:n3=\"ftp://example.org\"/>\n   </n1:elem2>";
    let first = format!(
        "<n0:local xmlns:n0=\"foo:bar\"\n          xmlns:n3=\"ftp://example.org\">\n   {elem2}\n</n0:local>"
    );
    let second = format!(
        "<n2:pdu xmlns:n1=\"http://example.com\"\n        xmlns:n2=\"http://foo.example\"\n        xml:lang=\"fr\"\n        xml:space=\"preserve\">\n   {elem2}\n</n2:pdu>"
    );
    let expected = "<n1:elem2 xmlns:n1=\"http://example.net\" xml:lang=\"en\">\n      <n3:stuff xmlns:n3=\"ftp://example.org\"></n3:stuff>\n   </n1:elem2>";
    for envelope in [&first, &second] {
        assert_eq!(form(envelope, "elem2", None, "").as_deref(), Ok(expected));
    }
}

/// Canonical XML 1.0, section 3.2 (W3C Recommendation, 15 March 2001,
/// <https://www.w3.org/TR/xml-c14n10/>): all whitespace in content is kept,
/// so the form is the document itself.
#[test]
fn writes_the_example_of_whitespace_in_content() {
    let xml = "<doc>\n   <clean>   </clean>\n   <dirty>   A   B   </dirty>\n   <mixed>\n      A\n      <clean>   </clean>\n      B\n      <dirty>   A   B   </dirty>\n      C\n   </mixed>\n</doc>";
    assert_eq!(form(xml, "doc", None, "").as_deref(), Ok(xml));
}

/// Canonical XML 1.0, section 3.3, without its DTD, so `e9` gets no
/// default attribute. The exclusive form also leaves out the unused
/// `xmlns:a` of `e6` and `e9`; the rest is the recommendation's form.
#[test]
fn writes_the_example_of_start_and_end_tags() {
    let xml = "<doc>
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
</doc>";
    let expected = "<doc>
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
</doc>";
    assert_eq!(form(xml, "doc", None, "").as_deref(), Ok(expected));
}

/// Canonical XML 1.0, section 3.4, without its DTD: the lines whose
/// attributes need no declared type.
#[test]
fn writes_the_example_of_character_references() {
    let xml = "<doc>
   <text>First line&#x0d;&#10;Second line</text>
   <value>&#x32;</value>
   <compute><![CDATA[value>\"0\" && value<\"10\" ?\"valid\":\"error\"]]></compute>
   <compute expr='value>\"0\" &amp;&amp; value&lt;\"10\" ?\"valid\":\"error\"'>valid</compute>
   <norm attr=' &apos;   &#x20;&#13;&#xa;&#9;   &apos; '/>
</doc>";
    let expected = "<doc>
   <text>First line&#xD;
Second line</text>
   <value>2</value>
   <compute>value&gt;\"0\" &amp;&amp; value&lt;\"10\" ?\"valid\":\"error\"</compute>
   <compute expr=\"value>&quot;0&quot; &amp;&amp; value&lt;&quot;10&quot; ?&quot;valid&quot;:&quot;error&quot;\">valid</compute>
   <norm attr=\" '    &#xD;&#xA;&#x9;   ' \"></norm>
</doc>";
    assert_eq!(form(xml, "doc", None, "").as_deref(), Ok(expected));
}

/// Canonical XML 1.0, section 3.6: the form is UTF-8. Coral reads a
/// response as UTF-8, so only the character reference is kept.
#[test]
fn writes_the_example_of_utf8() {
    let form = form("<doc>&#169;</doc>", "doc", None, "").expect("the form");
    assert_eq!(form.as_bytes(), b"<doc>\xC2\xA9</doc>");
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
