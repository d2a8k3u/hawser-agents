use hawser_agents_core::canonical;
use hawser_agents_core::history::{History, Message, Piece};
use hawser_agents_core::protocol::ToolOutcome;

fn user(seq: u64) -> Message {
    Message::user("hi".to_owned(), seq)
}

fn assistant(seq: u64) -> Message {
    Message::assistant(vec![Piece::Text("thinking".to_owned())], seq)
}

fn tool(seq: u64) -> Message {
    Message::tool(
        "c1".to_owned(),
        ToolOutcome::Output(canonical::string("ok")),
        seq,
    )
}

fn history_of(messages: Vec<Message>) -> History {
    let mut history = History::default();
    for message in messages {
        history.push(message);
    }
    history
}

fn two_droppable_groups_before_the_latest() -> History {
    history_of(vec![
        user(0),
        assistant(2),
        tool(4),
        assistant(6),
        tool(8),
        assistant(10),
    ])
}

#[test]
fn recorded_trim_matches_only_whole_oldest_groups() {
    let history = two_droppable_groups_before_the_latest();
    let cases = [
        ("oldest group", 2, Some(2), Some(4), Some(1)),
        ("both droppable groups", 4, Some(2), Some(8), Some(2)),
        ("half of the oldest group", 1, Some(2), Some(2), None),
        ("from_seq one early", 2, Some(1), Some(4), None),
        ("from_seq one late", 2, Some(3), Some(4), None),
        ("to_seq one late", 2, Some(2), Some(5), None),
        ("every group with the latest", 5, Some(2), Some(10), None),
        ("opaque parts only", 0, None, None, Some(0)),
        ("no message with seqs", 0, Some(2), Some(4), None),
        ("messages without seqs", 2, None, None, None),
    ];

    for (case, dropped, from_seq, to_seq, groups) in cases {
        assert_eq!(
            history.recorded_trim(dropped, from_seq, to_seq),
            groups,
            "{case}"
        );
    }
}

#[test]
fn recorded_trim_of_a_history_without_groups_matches_nothing() {
    let history = history_of(vec![user(0)]);

    assert_eq!(history.recorded_trim(1, Some(0), Some(0)), None);
}
