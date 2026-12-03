use crate::job::{Options, expand};

#[test]
fn slack_actions_reject_job_only_uniqueness_options() {
    let options =
        syn::parse_str::<Options>("unique_for = 30.minutes(), unique_via = \"coordination\"").expect("job options");
    let implementation = syn::parse_quote! { impl Action { async fn handle(self) {} } };
    let error =
        crate::slack::expand_action(options, implementation).expect_err("Slack action uniqueness is not supported");
    assert!(error.to_string().contains("unique"), "{error}");
}

#[test]
fn ordinary_job_keeps_an_unrelated_unique_id_helper() {
    let options = syn::parse_str::<Options>("").expect("ordinary declaration");
    let implementation = syn::parse_quote! {
        impl Ordinary {
            async fn unique_id(&self) -> usize { 1 }
            async fn handle(self) {}
        }
    };
    expand(options, implementation).expect("ordinary helpers must not acquire a uniqueness signature constraint");
}

#[test]
fn unique_declaration_rejects_debounce_with_a_diagnostic() {
    let error = match syn::parse_str::<Options>(
        "unique_for = 30.minutes(), unique_via = \"coordination\", debounce_for = 1.seconds()",
    ) {
        Err(error) => error,
        Ok(_) => panic!("conflicting declaration must reject"),
    };
    assert!(error.to_string().contains("debounce_for"), "{error}");
}

#[test]
fn unique_lifetime_requires_a_named_store_diagnostic() {
    let error = match syn::parse_str::<Options>("unique_for = 30.minutes()") {
        Err(error) => error,
        Ok(_) => panic!("unpaired declaration must be rejected"),
    };
    assert!(error.to_string().contains("unique_via"), "{error}");
}

#[test]
fn declaration_expands_with_runtime_unique_id() {
    let mut declaration: syn::ItemImpl = syn::parse_quote! {
        #[job(name = "products.rebuild", unique_for = 30.minutes(), unique_via = "queue_coordination")]
        impl RebuildProduct {
            fn unique_id(&self) -> String {
                format!("tenant:{}:product:{}", self.tenant_id, self.product_id)
            }

            async fn handle(self) {}
        }
    };
    let attribute = declaration.attrs.remove(0);
    let options = attribute
        .parse_args::<Options>()
        .expect("the job declaration must accept unique_for expressions and a named unique_via store");
    let expanded = expand(options, declaration).expect("a borrowed runtime unique_id must expand");
    let generated: syn::File = syn::parse2(expanded).expect("the expanded declaration must be Rust syntax");

    let forwards_identity = generated.items.iter().any(|item| {
        let syn::Item::Impl(implementation) = item else {
            return false;
        };
        implementation.trait_.is_some()
            && implementation
                .items
                .iter()
                .any(|item| matches!(item, syn::ImplItem::Fn(method) if method.sig.ident == "unique_id"))
    });
    assert!(
        forwards_identity,
        "the generated Job implementation must forward unique_id"
    );
}
