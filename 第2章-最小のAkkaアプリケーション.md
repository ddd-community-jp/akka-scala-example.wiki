# 最小のAkkaアプリケーション

## クローンとビルドとテストインターフェイス

### sbtでビルドする

```bash
sbt clean compile test
```

- あれ？　じゃあ、`sbt assembly && java -jar target/scala-2.12/goticks-assembly-1.0.jar` って何やってんだっけ。サーバ立てるだけ？
- sbt assembly
    - jarファイルを作る
    - `akka-in-action\project\plugins.sbt` ここらへん
- sbt clean compile test
    - コンパイルしてtest実行（jarファイルはつくらない）
    - sbt test だけでも実行できる
    - [sbt Reference Manual](https://www.scala-sbt.org/1.x/docs/ja/Getting-Started.html)を参考

- sbt というビルドツールが1個だけっていうのは強い

### GoTicks.com RESTサーバーの構築

- `:=`という表記が、`{"tickets":10}`に展開されるのって、よくあるやつなんでしたっけ…？ それともhttpieの記法？
    - そうっぽい。
    - [curlに変わる便利コマンドHTTPieを使ってみた \- Qiita](https://qiita.com/ytabuchi/items/02fa15ac209823a4d19f)

- まだこの時点では単純なCRUDであり、まだActrorシステムではない！

## アプリケーションでのActorの探求

### アプリケーションの構造

#### 気づき

>ここの図は[Manning](https://www.manning.com/books/akka-in-action)が無料で公開しているドキュメントの図のリンクを張っています。

![図2.1](https://drek4537l1klr.cloudfront.net/roestenburg/Figures/02fig01.jpg)

- ActorSystem→RestApi→BoxOffice→TicketSellerの4階層でアクターが作れられている感じ?

![図2.2](https://drek4537l1klr.cloudfront.net/roestenburg/Figures/02fig02_alt.jpg)

#### 疑問

- > RestApiインターフェイスは本アプリケーションのトップレベルのアクターとなる(P.43 図2-1)
    - 実装的にはRestApiインターフェイスはActorに見えないが...
    - メッセージを作成してActorに送るものは（実装がakka-actorではなくても）概念上はActorということかな？
    - :memo:  ```val api = new RestApi(system, requestTimeout(config)).routes // the RestApi provides a Route
val bindingFuture: Future[ServerBinding] = Http().bindAndHandle(api, host, port) //Starts the HTTP server``` のように Http().bindAndHandle にインスタンスを渡したら、内部でActor化されていそう。

- 以下の書き方を初めてみたけど、objectとして定義したものをActorを継承した別のクラス内で使用している？ こういう分割した書き方のほうがよい？
    - `_`にいろいろな意味を含める悪癖?
    - `_`をつけないと接頭語に`TicketSeller`をつけないといけない
    - import TicketSeller.* しているイメージ
```scala
class TicketSeller(event: String) extends Actor {
  import TicketSeller._
```

### チケット販売を行うアクター-TicketSeller
#### 気づき

- ticketsはイミュータブルであるべき、とは言っているけどここではミュータブルにしている。
    - すみません、ifの話をしていたのを、勘違いしてました。
    - イミュータブルに書き換えるとどんな感じになるかな
    - イミュータブルの意味とは
        - Vectorはイミュータブル。破壊的変更はできず、要素の追加・削除は、新しく中身がコピーされたものが出来上がる。
        - tickets は変数 (var) なので、差し替えは可能。
        - Scalaは基本イミュータブルなリストしか無い
    - 実際の実装はイミュータブルでした

#### 疑問
- P.48 コードに出てくる `nrOfTickets` って何の略だろう？
    - 「number of tickets」かな
- IDはどこで管理しているんだろう

>BoxOffice.scala

ここでIDの作成

```scala=
        val newTickets = (1 to tickets).map { ticketId =>
          TicketSeller.Ticket(ticketId)
        }.toVector
```

>TicketSeller.scala

ここで前に使ったIDを飛ばす→drop

```scala=
      if(entries.size >= nrOfTickets) {
        sender() ! Tickets(event, entries)
        tickets = tickets.drop(nrOfTickets)
      }
```

「作成済みのイベントにチケットを補充する」という実装は用意されていないっぽい

### BoxOfficeアクター

#### 気づき

- 「別のアクターのcontextから作られたアクターは、小アクターとなり、その親アクターの監視下に置かれます」
    - 1章で学んだ階層構造だ

#### 疑問

- P50. の処理の流れとコードが同期が取れなかった(すいません教えて下さい)
    - 多分本文中では以下が省かれているせいだと思います(`BoxOffice.scala`)
    - ask:RestApiスリープして、返信があったら再度処理開始(同期メッセージ)
    - 後ろのlはIterableイベント
    - pipeは

>BoxOffice.scala

```scala=68
      def getEvents = context.children.map { child =>
        self.ask(GetEvent(child.path.name)).mapTo[Option[Event]]
      }
      def convertToEvents(f: Future[Iterable[Option[Event]]]) =
        f.map(_.flatten).map(l=> Events(l.toVector))

      pipe(convertToEvents(Future.sequence(getEvents))) to sender()
```

```scala=58
    case GetEvent(event) =>
      def notFound() = sender() ! None
      def getEvent(child: ActorRef) = child forward TicketSeller.GetEvent
      context.child(event).fold(notFound())(getEvent)
```

```scala
    // Line58-61の書き換え
    case GetEvent(event) =>
      context.child(event) match {
        case Some(child) =>
          // TicketSellerアクターに対してメッセージをforwardする
          child forward TicketSeller.GetEvent
        case None =>
          sender() ! None
      }
```

```scala
// List 2.19
case GetEvents =>
     import akka.pattern.ask
     import akka.pattern.pipe
     
     def getEvents = context.children.map { child =>
       self.ask(GetEvent(child.path.name)).mapTo[Option[Event]]
    // ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
    // ここで自身に対して GetEvent メッセージを発行して, 結果を待つ => Futureを得る
     }
     def convertToEvents(f: Future[Iterable[Option[Event]]]) =
       f.map(_.flatten).map(l=> Events(l.toVector))
   
     pipe(convertToEvents(Future.sequence(getEvents))) to sender()
```

図解
![](https://cdn.discordapp.com/attachments/386371602490720260/777096504409063434/6-1.jpg)

- ここで読んでいるcontextっていうのは、ActorSystemのcontextってことですかね。
    - いきなり唐突にcontextがimportされているので、どこから来ているのかがよくわかっていない。
    - BoxOfficeActorのcontext、ですね。自分を頂点とするActorの木構造のことをcontextと呼んでいる、はず。
    - 暗黙的な（implict） execution などを 展開する
```scala=28
class BoxOffice(implicit timeout: Timeout) extends Actor {
  import BoxOffice._
  import context._


  def createTicketSeller(name: String) =
    context.actorOf(TicketSeller.props(name), name)
```
- Scalaの記法なんだろうけど、これなんて呼び方しているんでしたっけ？
    - この動きってなんでしたっけ。ぱっとみ、Haskellなどの関数適用($)っぽく見える。
        - sender(EventCreated(Event(name, tickets))) みたいな
    - Akkaのメソッドでtell
        - Askは `?`
        - `eventTickets` のインスタンスのTicketSellerに対してtell(非同期メソッド)を送る
```scala=43
        eventTickets ! TicketSeller.Add(newTickets)
        sender() ! EventCreated(Event(name, tickets))
```
- 空の Tickets メッセージを送るとどうなるの？

```
http POST 192.168.0.6:5000/events/RHCP/tickets tickets:=8                                      21:40:17
HTTP/1.1 404 Not Found
Content-Length: 83
Content-Type: text/plain; charset=UTF-8
Date: Sat, 14 Nov 2020 12:40:36 GMT
Server: GoTicks.com REST API

The requested resource could not be found but may be available again in the future.
```

>RestApi.scala

```scala
   def ticketsRoute =
    pathPrefix("events" / Segment / "tickets") { event =>
      post {
        pathEndOrSingleSlash {
          // POST /events/:event/tickets
          entity(as[TicketRequest]) { request =>
            onSuccess(requestTickets(event, request.tickets)) { tickets =>
              if(tickets.entries.isEmpty) complete(NotFound)
              else complete(Created, tickets)
            }
          }
        }
      }
    }
```

`tickets.entries.isEmpty`空っぽなのでNotFoundになる

#### flattenとは

```
scala.collection.generic.GenericTraversableTemplate
def flatten[B](implicit asTraversable: A => GenTraversableOnce[B]): CC[B]
Converts this collection of traversable collections into a collection formed by the elements of these traversable collections.
The resulting collection's type will be guided by the static type of collection. For example:
    val xs = List(
               Set(1, 2, 3),
               Set(1, 2, 3)
             ).flatten
    // xs == List(1, 2, 3, 1, 2, 3)

    val ys = Set(
               List(1, 2, 3),
               List(3, 2, 1)
             ).flatten
    // ys == Set(1, 2, 3)
    
Params:
asTraversable – an implicit conversion which asserts that the element type of this collection is a GenTraversable.
Type parameters:
B – the type of the elements of each traversable collection.
Returns:
a new collection resulting from concatenating all element collections.
  sbt: org.scala-lang:scala-library:2.12.3:jar
```

Discordのコメント

```
いま、こんなイメージ
f.map(.flatten).map(l=> Events(l.toVector))

f:  Future[Iterable[Option[Event]]]
 : Iterable[Option[Event]]
l : Event
flatten自体が、Optionは勝手に省いてくれるらしい
bashもある＞ワンライナー病
C#のLinqもある
sender() がイベント送信元へ送るやつ → RestAPI
```

### RestApi

## クラウドへ

>Heroku触ったこと無いので、触ったことある方にデモしてもらいたい

出来ました。

#### 気づき

#### 疑問


### Heroku上にアプリケーションを作成する

### Herokuにデプロイして実行する

## まとめ


## 放課後の話題

* Scalaでは記号のメソッド名を定義できる
    * 悪名高き `/:`, `:\` とか

## 非同期

- https://mashi.hatenablog.com/entry/2014/11/24/010417
- https://mashi.hatenablog.com/entry/2014/12/08/000149
