use laravel::validation::{Rule, Rules, Schema, Validate};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize, Validate)]
#[validate(anyone)]
#[expect(dead_code, reason = "the tests read only the declared rules")]
struct Address {
    #[validate(required, max_length(100))]
    city: String,
}

#[derive(Deserialize, Validate)]
#[validate(anyone)]
#[expect(dead_code, reason = "the tests read only the declared rules")]
struct Order {
    #[validate(required, one_of("ship", "pickup"))]
    delivery: String,
    #[validate(required_if(delivery, "ship"), nested)]
    address: Option<Address>,
    #[validate(max_items(3), each(min_length(2)))]
    tags: Vec<String>,
    #[validate(between(1, 10))]
    quantity: u32,
}

fn described(rules: &[Rule]) -> Vec<(&'static str, Vec<Value>)> {
    rules.iter().map(|rule| (rule.name(), rule.parameters())).collect()
}

#[test]
fn a_derived_input_describes_its_fields_rules_and_nested_shapes() {
    let rules = Order::declared_rules();
    let fields: Vec<_> = rules.fields().collect();
    let names: Vec<_> = fields.iter().map(|field| field.name()).collect();
    assert_eq!(names, ["delivery", "address", "tags", "quantity"]);

    let [delivery, address, tags, quantity] = fields.as_slice() else {
        unreachable!();
    };

    assert_eq!(
        described(delivery.rules()),
        [
            ("required", vec![]),
            ("string", vec![]),
            ("one_of", vec![json!(["ship", "pickup"])])
        ]
    );
    assert!(!delivery.is_nullable());
    assert!(delivery.schema().is_none());

    assert_eq!(
        described(address.rules())[0],
        ("required_if", vec![json!("delivery"), json!("ship")])
    );
    assert!(address.is_nullable());
    let Some(Schema::Object(address_rules)) = address.schema() else {
        panic!("an `Option<Address>` is an object on a nullable field");
    };
    let city = address_rules.fields().next().unwrap();
    assert_eq!(city.name(), "city");
    assert_eq!(
        described(city.rules()),
        [
            ("required", vec![]),
            ("string", vec![]),
            ("max_length", vec![json!(100)])
        ]
    );

    assert!(described(tags.rules()).contains(&("max_items", vec![json!(3)])));
    let Some(Schema::List(item)) = tags.schema() else {
        panic!("a `Vec<String>` with `each` rules is a list");
    };
    let Schema::Values(item_rules) = *item else {
        panic!("a list of strings has value rules");
    };
    assert!(described(&item_rules).contains(&("min_length", vec![json!(2)])));

    assert!(described(quantity.rules()).contains(&("between", vec![json!(1), json!(10)])));
}

#[test]
fn rules_built_by_hand_describe_their_settings() {
    let rules = Rules::new()
        .field("email", [Rule::required(), Rule::email()])
        .alias("email", "mail")
        .nullable("nickname")
        .sometimes("bio")
        .field("bio", [Rule::max_length(500)]);

    let fields: Vec<_> = rules.fields().collect();
    let [email, nickname, bio] = fields.as_slice() else {
        unreachable!();
    };

    assert_eq!(email.aliases(), ["mail"]);
    assert_eq!(described(email.rules()), [("required", vec![]), ("email", vec![])]);
    assert!(!email.is_nullable() && !email.is_sometimes());
    assert!(nickname.is_nullable() && nickname.rules().is_empty());
    assert!(bio.is_sometimes());
}

#[test]
fn rules_name_their_constructors_and_arguments() {
    let cases = [
        (Rule::uuid(None), "uuid", vec![Value::Null]),
        (Rule::uuid(4), "uuid", vec![json!(4)]),
        (Rule::regex(r"\A[a-z]+\z").unwrap(), "regex", vec![json!(r"\A[a-z]+\z")]),
        (Rule::url(["https"]), "url", vec![json!(["https"])]),
        (Rule::max_value(u128::MAX), "max_value", vec![json!(u128::MAX)]),
        (Rule::max_value(f64::NAN), "max_value", vec![json!("NaN")]),
        (Rule::min_value(0.5), "min_value", vec![json!(0.5)]),
        (Rule::decimal_between(1, 2), "decimal_between", vec![json!(1), json!(2)]),
        (Rule::contains(["a", "b"]), "contains", vec![json!(["a", "b"])]),
        (Rule::password(), "password", vec![]),
        (Rule::date(), "date", vec![]),
    ];

    for (rule, name, parameters) in cases {
        assert_eq!((rule.name(), rule.parameters()), (name, parameters));
    }
}
