use db::{
    Database, ParamLayout, Pipeline, PipelineDescriptor, ReadError, SubmitError, Target,
    TicketError,
};
use futures::executor::block_on;

#[derive(db::Table, db::Params)]
struct Stock {
    #[vitreon(primary_key)]
    sku: i64,
    available: i64,
}

#[derive(db::Schema)]
#[allow(dead_code)]
struct Shop {
    stock: Stock,
}

fn add_stock() -> Pipeline<Shop, Stock, db::Insert<Stock>> {
    let params = Stock::layout();
    Pipeline::<Shop>::new(PipelineDescriptor {
        operation: Stock::insert().values(params.slots()),
        params,
    })
}

#[test]
fn tickets_and_buffers_only_resolve_on_their_recording_transaction() {
    block_on(async {
        let db = Database::<Shop>::create(&Target::temporary())
            .await
            .unwrap();
        let add = db.prepare(&add_stock()).await.unwrap();
        let list = Pipeline::<Shop>::new(PipelineDescriptor {
            operation: Stock::select(Stock::sku),
            params: ParamLayout::<()>::new(),
        });
        let list = db.prepare(&list).await.unwrap();
        let mut first = db.begin().await.unwrap();
        let mut second = db.begin().await.unwrap();

        let mut first_encoder = first.encoder();
        let read = first_encoder.read(list.bind(()).unwrap()).unwrap();
        let write = first_encoder
            .write(
                add.bind(Stock {
                    sku: 42,
                    available: 2,
                })
                .unwrap(),
            )
            .unwrap();

        assert!(matches!(
            second.readback(read).await,
            Err(ReadError::Ticket(TicketError::WrongTransaction))
        ));
        assert_eq!(
            second.submit(first_encoder.finish()).await,
            Err(SubmitError::WrongTransaction)
        );

        let mut unsubmitted = first.encoder();
        let unread = unsubmitted.read(list.bind(()).unwrap()).unwrap();
        let unwritten = unsubmitted
            .write(
                add.bind(Stock {
                    sku: 51,
                    available: 4,
                })
                .unwrap(),
            )
            .unwrap();
        drop(unsubmitted);
        assert!(matches!(
            first.readback(unread).await,
            Err(ReadError::Ticket(TicketError::NotSubmitted))
        ));
        assert_eq!(
            second.commit().await.unwrap().output(write),
            Err(TicketError::WrongTransaction)
        );
        assert_eq!(
            first.commit().await.unwrap().output(unwritten),
            Err(TicketError::NotSubmitted)
        );
    });
}
