//! Right pane: the form that creates or edits a profile.

use std::fmt;

use iced::widget::{
    button, column, container, pick_list, row, scrollable, space, text, text_editor, text_input,
};
use iced::{Alignment, Element, Length};
use kafka_explorer_core::{SaslMechanism, Security};

use crate::app::{App, Message};
use crate::state::{FormField, Load, ProfileForm};
use crate::strings;

const MAX_WIDTH: f32 = 560.0;
const LABEL_SIZE: f32 = 13.0;
const HINT_SIZE: f32 = 12.0;
const EXTRA_HEIGHT: f32 = 110.0;

/// A pick-list option: a value with its on-screen label.
#[derive(Clone, PartialEq)]
struct Choice<T> {
    value: T,
    label: &'static str,
}

impl<T> fmt::Display for Choice<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label)
    }
}

fn security_choices() -> Vec<Choice<Security>> {
    [
        (Security::Plaintext, strings::SECURITY_PLAINTEXT),
        (Security::Ssl, strings::SECURITY_SSL),
        (Security::SaslPlaintext, strings::SECURITY_SASL_PLAINTEXT),
        (Security::SaslSsl, strings::SECURITY_SASL_SSL),
    ]
    .into_iter()
    .map(|(value, label)| Choice { value, label })
    .collect()
}

fn mechanism_choices() -> Vec<Choice<SaslMechanism>> {
    [
        (SaslMechanism::Plain, "PLAIN"),
        (SaslMechanism::ScramSha256, "SCRAM-SHA-256"),
        (SaslMechanism::ScramSha512, "SCRAM-SHA-512"),
    ]
    .into_iter()
    .map(|(value, label)| Choice { value, label })
    .collect()
}

/// A pick list over `choices` with the one holding `current` selected.
fn choose<'a, T: Clone + PartialEq + 'a>(
    choices: Vec<Choice<T>>,
    current: &T,
    on_pick: impl Fn(T) -> FormField + 'a,
) -> Element<'a, Message> {
    let selected = choices.iter().find(|c| c.value == *current).cloned();
    pick_list(choices, selected, move |c: Choice<T>| {
        Message::FormChanged(on_pick(c.value))
    })
    .width(Length::Fill)
    .into()
}

pub fn view<'a>(app: &'a App, form: &'a ProfileForm) -> Element<'a, Message> {
    let title = match &form.original_name {
        None => strings::NEW_PROFILE_TITLE.to_string(),
        Some(name) => format!("{} «{name}»", strings::EDIT_PROFILE_TITLE),
    };
    let mut fields = column![
        text(title).size(20),
        field(
            strings::FIELD_NAME,
            text_input("", &form.name).on_input(|v| Message::FormChanged(FormField::Name(v))),
        ),
        field(
            strings::FIELD_SERVERS,
            text_input(strings::FIELD_SERVERS_HINT, &form.bootstrap_servers)
                .on_input(|v| Message::FormChanged(FormField::Servers(v))),
        ),
        field(
            strings::FIELD_SECURITY,
            choose(security_choices(), &form.security, FormField::Security),
        ),
    ]
    .spacing(12)
    .width(Length::Fill)
    .max_width(MAX_WIDTH);

    if form.uses_sasl() {
        let password_hint = if form.original_name.is_some() {
            strings::PASSWORD_KEEP
        } else {
            ""
        };
        fields = fields
            .push(field(
                strings::FIELD_MECHANISM,
                choose(
                    mechanism_choices(),
                    &form.sasl_mechanism,
                    FormField::Mechanism,
                ),
            ))
            .push(field(
                strings::FIELD_USERNAME,
                text_input("", &form.username)
                    .on_input(|v| Message::FormChanged(FormField::Username(v))),
            ))
            .push(field(
                strings::PASSWORD,
                text_input(password_hint, &form.password)
                    .secure(true)
                    .on_input(|v| Message::FormChanged(FormField::Password(v))),
            ));
        if !app.passwords_persist() {
            fields = fields.push(hint(strings::PASSWORD_NOT_STORED));
        }
    }
    if form.uses_ssl() {
        fields = fields.push(field(
            strings::FIELD_CA_FILE,
            text_input(strings::FIELD_CA_FILE_HINT, &form.ca_file)
                .on_input(|v| Message::FormChanged(FormField::CaFile(v))),
        ));
    }
    fields = fields.push(
        column![
            text(strings::FIELD_EXTRA).size(LABEL_SIZE),
            text_editor(&form.extra_editor)
                .on_action(Message::FormExtraAction)
                .height(EXTRA_HEIGHT),
            hint(strings::FIELD_EXTRA_HINT),
        ]
        .spacing(4),
    );
    if let Some(error) = &form.error {
        fields = fields.push(text(error.as_str()).size(LABEL_SIZE).style(text::danger));
    }
    fields = fields.push(buttons(app, form));
    if let Some(result) = test_result(&form.test) {
        fields = fields.push(result);
    }

    // `spacing` embeds the scrollbar beside the form instead of over it.
    scrollable(container(fields).padding(20))
        .spacing(2)
        .width(Length::Fill)
        .height(Length::Fill)
        .into()
}

fn field<'a>(label: &'a str, input: impl Into<Element<'a, Message>>) -> Element<'a, Message> {
    column![text(label).size(LABEL_SIZE), input.into()]
        .spacing(4)
        .into()
}

fn hint(message: &str) -> Element<'_, Message> {
    text(message).size(HINT_SIZE).style(text::secondary).into()
}

fn buttons<'a>(app: &'a App, form: &'a ProfileForm) -> Element<'a, Message> {
    let testing = form.test == Load::Loading;
    let mut buttons = row![
        button(text(strings::TEST_CONNECTION))
            .on_press_maybe((!testing).then_some(Message::FormTest))
            .style(crate::view::action),
        button(text(strings::SAVE)).on_press(Message::FormSave),
        button(text(strings::CANCEL))
            .on_press(Message::FormCancel)
            .style(crate::view::action),
        space::horizontal(),
    ]
    .spacing(8)
    .align_y(Alignment::Center);
    if let Some(name) = &form.original_name {
        let armed = app.delete_armed.as_deref() == Some(name.as_str());
        buttons = buttons.push(if armed {
            button(text(strings::DELETE_CONFIRM))
                .on_press(Message::DeleteProfile(name.clone()))
                .style(button::danger)
        } else {
            button(text(strings::DELETE_PROFILE))
                .on_press(Message::ArmDelete(name.clone()))
                .style(crate::view::action)
        });
    }
    buttons.into()
}

fn test_result(test: &Load<()>) -> Option<Element<'_, Message>> {
    let line = match test {
        Load::Idle => return None,
        Load::Loading => {
            return Some(
                row![
                    text(strings::TESTING).size(LABEL_SIZE),
                    button(text(strings::CANCEL).size(LABEL_SIZE))
                        .on_press(Message::FormTestCancel)
                        .style(crate::view::action)
                        .padding([2, 8]),
                ]
                .spacing(8)
                .align_y(Alignment::Center)
                .into(),
            );
        }
        Load::Ready(()) => text(strings::TEST_OK).style(text::success),
        Load::Failed(message) => text(message.as_str()).style(text::danger),
    };
    Some(line.size(LABEL_SIZE).into())
}
