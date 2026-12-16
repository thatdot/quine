package com.thatdot.apidocs.readonly

import scala.util.matching.Regex

import com.raquo.laminar.api.L._
import com.raquo.laminar.codecs.Codec
import com.raquo.laminar.nodes.TextNode

/** Markdown renderer.
  *
  * Arbitrary Markdown syntax is not supported. Instead, this renderer aims to support a minimal subset of
  * Markdown that (1) complies with CommonMark (2) suffices for writing OpenAPI descriptions and (3) avoids
  * "gotchas". In pursuit of these three goals, the comprehensive list of supported features is as follows:
  *
  *   - Paragraphs, separated by blank lines.
  *   - A line ending in two spaces or `\` denotes a line break *within* a paragraph.
  *   - Headings (`# Heading`, or text underlined with `===` or `---`)
  *   - *Emphasis* and **strong emphasis** (with `*` or `_`)
  *   - `Inline code`, and code blocks (fenced by lines of three backticks or three tildes)
  *   - Bullet and numbered lists, one level deep
  *   - Links: `[text](url)`, `<https://...>`, or a bare URL
  *   - Horizontal rules (`---`)
  *   - Backslash escapes (`\*`)
  *   - HTML blocks (only `<pre>`, `<em>`, and `<b>`)
  */
object Markdown {

  /** Given Markdown text, returns a `div` with class `api-docs-markdown` containing its rendering. */
  def apply(text: String): HtmlElement =
    div(cls := "api-docs-markdown", blocks(text.replace("\r\n", "\n").split('\n').toList))

  // Lines that begin (or, for `FenceClose`, `PreClose` and `SetextUnderline`, end) a block.
  private val FenceOpen: Regex = """( {0,3})(`{3,}|~{3,})(.*)""".r
  private val FenceClose: Regex = """ {0,3}(`{3,}|~{3,})[ \t]*""".r
  private val PreOpen: Regex = """ {0,3}<pre>[ \t]*""".r
  private val PreClose: Regex = """ {0,3}</pre>[ \t]*""".r
  private val AtxHeading: Regex = """ {0,3}(#{1,6})(?:[ \t]+(.*))?""".r
  private val AtxClosingHashes: Regex = """(^|[ \t]+)#+[ \t]*$""".r
  private val SetextUnderline: Regex = """ {0,3}(=+|-+)[ \t]*""".r
  private val ThematicBreak: Regex = """ {0,3}([-*_])(?:[ \t]*\1){2,}[ \t]*""".r
  private val Bullet: Regex = """\s*[-*+]\s+(.*)""".r
  private val Numbered: Regex = """\s*(\d{1,9})[.)]\s+(.*)""".r

  private def blocks(lines: List[String]): List[HtmlElement] = lines match {
    case Nil => Nil
    case line :: rest if line.trim.isEmpty => blocks(rest)
    case FenceOpen(indent, fence, info) :: rest if !(fence.head == '`' && info.contains('`')) =>
      val (code, after) = rest.span(!closesFence(fence, _))
      val unindented = code.map(l => l.drop(math.min(indent.length, l.takeWhile(_ == ' ').length)))
      pre(cls := "api-docs-code", unindented.mkString("\n")) :: blocks(after.drop(1))
    case PreOpen() :: rest if rest.exists(PreClose.matches) =>
      val (code, after) = rest.span(!PreClose.matches(_))
      pre(cls := "api-docs-code api-docs-preformatted", code.mkString("\n")) :: blocks(after.drop(1))
    case AtxHeading(hashes, content) :: rest =>
      heading(hashes.length, AtxClosingHashes.replaceFirstIn(Option(content).getOrElse(""), "").trim) :: blocks(rest)
    case ThematicBreak(_) :: rest => hr() :: blocks(rest)
    case first :: _ if listItemContent(first, ordered = Numbered.matches(first)).isDefined =>
      val ordered = Numbered.matches(first)
      val (items, after) = listItems(lines, ordered, Nil)
      val lis = items.map(item => li(inline(joinLines(item))))
      val start = first match {
        case Numbered(number, _) if number.toInt != 1 => htmlAttr("start", Codec.stringAsIs) := number.toInt.toString
        case _ => emptyMod
      }
      (if (ordered) ol(start, lis) else ul(lis)) :: blocks(after)
    case first :: rest =>
      val (more, after) = rest.span(l => l.trim.nonEmpty && !interruptsParagraph(l))
      after match {
        case SetextUnderline(marks) :: afterHeading =>
          heading(if (marks.head == '=') 1 else 2, joinLines(first :: more)) :: blocks(afterHeading)
        case _ => p(inline(joinLines(first :: more))) :: blocks(after)
      }
  }

  private def heading(level: Int, text: String): HtmlElement =
    // Descriptions sit under the page's own headings.
    htmlTag(s"h${math.min(level + 3, 6)}")(cls := "api-docs-markdown-heading", inline(text))

  private def closesFence(fence: String, line: String): Boolean = line match {
    case FenceClose(close) => close.head == fence.head && close.length >= fence.length
    case _ => false
  }

  /** Whether `line` ends the paragraph above it. (A numbered list must start at 1 to interrupt a paragraph.) */
  private def interruptsParagraph(line: String): Boolean =
    SetextUnderline.matches(line) || FenceOpen.matches(line) || PreOpen.matches(line) || AtxHeading.matches(line) ||
    ThematicBreak.matches(line) || Bullet.matches(line) ||
    (line match { case Numbered(number, _) => number.toInt == 1; case _ => false })

  /** Returns the text of `line` after its list marker, if `line` is an item of a numbered (`ordered`) or bullet list. */
  private def listItemContent(line: String, ordered: Boolean): Option[String] = line match {
    case _ if ThematicBreak.matches(line) => None
    case Numbered(_, content) if ordered => Some(content)
    case Bullet(content) if !ordered => Some(content)
    case _ => None
  }

  /** Splits leading list lines into items (each a list of lines), folding continuation lines into the item above.
    * Blank lines between items do not end the list.
    */
  @scala.annotation.tailrec
  private def listItems(
    lines: List[String],
    ordered: Boolean,
    acc: List[List[String]],
  ): (List[List[String]], List[String]) =
    lines match {
      case line :: rest if listItemContent(line, ordered).isDefined =>
        listItems(rest, ordered, List(listItemContent(line, ordered).get) :: acc)
      case line :: rest if line.trim.nonEmpty && !interruptsParagraph(line) =>
        listItems(rest, ordered, (acc.head :+ line) :: acc.tail)
      case _ =>
        val (blank, after) = lines.span(_.trim.isEmpty)
        if (blank.nonEmpty && after.headOption.exists(listItemContent(_, ordered).isDefined))
          listItems(after, ordered, acc)
        else (acc.reverse, lines)
    }

  /** Joins the lines of one paragraph or list item with `\n`, which [[inline]] renders as a space or line break. */
  private def joinLines(lines: List[String]): String =
    lines.map(_.dropWhile(c => c == ' ' || c == '\t')).mkString("\n").trim

  // Inline forms that start with a particular character (the code that tries them is in `formAt`).
  private val AsciiPunctuation = """!"#$%&'()*+,-./:;<=>?@[\]^_`{|}~"""
  private val CodeSpan: Regex = """(`+)(?!`)([\s\S]*?[^`])\1(?!`)""".r
  private val LinkTarget = """<[^<>\n]*>|[^\s()<]*(?:\([^\s()]*\)[^\s()<]*)*"""
  private val LinkTitle = """"[^"]*"|'[^']*'|\([^()]*\)"""
  private val MarkdownLink: Regex = s"""\\[([^\\]]*)\\]\\(\\s*($LinkTarget)(?:\\s+($LinkTitle))?\\s*\\)""".r
  private val AutoLink: Regex = """<(https?://[^\s<>]*)>""".r
  private val HtmlEmphasis: Regex = """<(em|b)>([\s\S]*?)</\1>""".r
  private val BareUrl: Regex = """https?://[^\s<>()]+[^\s<>().,;:]""".r

  /** Matches text wrapped in `n` copies of `marker`, as in `**strong**`. */
  private def wrappedIn(marker: Char, n: Int): Regex = {
    val run = s"\\$marker{$n}"
    val notAfterClose = if (marker == '_') "(?!\\w)" else "(?!\\*)"
    s"""$run(?=[^\\s$marker])([\\s\\S]*?[^\\s$marker])$run$notAfterClose""".r
  }
  private val Emphases: List[(Int, Regex, Regex)] = List(3, 2, 1).map(n => (n, wrappedIn('*', n), wrappedIn('_', n)))

  /** Given one paragraph's text, returns its inline nodes. */
  private def inline(text: String): List[Modifier[HtmlElement]] = {
    val out = List.newBuilder[Modifier[HtmlElement]]
    val plain = new StringBuilder
    def flushPlain(): Unit = if (plain.nonEmpty) { out += new TextNode(plain.result()); plain.clear() }
    var pos = 0
    while (pos < text.length)
      formAt(text, pos) match {
        case Some((node, end)) =>
          flushPlain()
          out += node
          pos = end
        case None if text.charAt(pos) == '\n' =>
          // A line ending in two spaces is followed by a line break; other line endings are spaces.
          val hardBreak = plain.toString.endsWith("  ")
          while (plain.nonEmpty && plain.last == ' ') plain.setLength(plain.length - 1)
          if (hardBreak) { flushPlain(); out += br() }
          else plain += ' '
          pos += 1
        case None =>
          plain += text.charAt(pos)
          pos += 1
      }
    flushPlain()
    out.result()
  }

  /** Given a paragraph's text and a position in it, returns the node for the inline form (other than plain text)
    * that starts at that position, along with the position just after the form.
    */
  private def formAt(text: String, pos: Int): Option[(Modifier[HtmlElement], Int)] = {
    val rest = text.substring(pos)
    def at(form: Regex)(toNode: Regex.Match => Modifier[HtmlElement]): Option[(Modifier[HtmlElement], Int)] =
      form.findPrefixMatchOf(rest).map(m => (toNode(m), pos + m.end))
    val afterWord = pos > 0 && (text.charAt(pos - 1).isLetterOrDigit || text.charAt(pos - 1) == '_')

    rest.head match {
      case '\\' if rest.length > 1 && rest(1) == '\n' => Some((br(), pos + 2))
      case '\\' if rest.length > 1 && AsciiPunctuation.contains(rest(1)) =>
        Some((new TextNode(rest.substring(1, 2)), pos + 2))
      case '`' =>
        // A run of backticks without a matching closing run is plain text.
        val run = rest.takeWhile(_ == '`')
        at(CodeSpan)(m => code(codeSpanText(m.group(2)))).orElse(Some((new TextNode(run), pos + run.length)))
      // Underscores inside a word (as in `snake_case`) are not emphasis.
      case marker @ ('*' | '_') if !(marker == '_' && afterWord) =>
        Emphases.iterator
          .flatMap { case (n, stars, underscores) =>
            at(if (marker == '*') stars else underscores) { m =>
              val content = inline(m.group(1))
              n match {
                case 1 => em(content)
                case 2 => strong(content)
                case _ => em(strong(content))
              }
            }
          }
          .nextOption()
      case '[' =>
        at(MarkdownLink) { m =>
          val target = Option(m.group(2)).filter(_.startsWith("<")).fold(m.group(2))(_.drop(1).dropRight(1))
          link(unescape(target), inline(m.group(1)), Option(m.group(3)).map(t => unescape(t.drop(1).dropRight(1))))
        }
      // Images are not supported, so their source is shown as plain text.
      case '!' if rest.startsWith("![") =>
        MarkdownLink
          .findPrefixMatchOf(rest.substring(1))
          .map(m => (new TextNode(rest.take(m.end + 1)), pos + m.end + 1))
      case '<' =>
        at(AutoLink)(m => link(m.group(1), List(new TextNode(m.group(1)))))
          .orElse(at(HtmlEmphasis) { m =>
            val content = inline(m.group(2))
            if (m.group(1) == "em") em(content) else strong(content)
          })
      case 'h' => at(BareUrl)(m => link(m.matched, List(new TextNode(m.matched))))
      case _ => None
    }
  }

  /** Returns the text a code span displays: line endings become spaces, and one space is removed from each end if
    * both ends have one (so that `` ` `` `` can show a backtick).
    */
  private def codeSpanText(raw: String): String = {
    val text = raw.replace('\n', ' ')
    if (text.length > 2 && text.head == ' ' && text.last == ' ' && text.exists(_ != ' ')) text.drop(1).dropRight(1)
    else text
  }

  /** Returns `text` with each backslash escape replaced by the character it escapes. */
  private def unescape(text: String): String =
    """\\([!-/:-@\[-`{-~])""".r.replaceAllIn(text, m => Regex.quoteReplacement(m.group(1)))

  /** A link, unless the target uses a scheme other than http(s) or mailto, in which case plain text. */
  private def link(
    url: String,
    content: List[Modifier[HtmlElement]],
    linkTitle: Option[String] = None,
  ): Modifier[HtmlElement] = {
    val lower = url.toLowerCase
    val external = lower.startsWith("http://") || lower.startsWith("https://")
    if (external || lower.startsWith("mailto:") || url.startsWith("/") || url.startsWith("#"))
      a(
        href := url,
        linkTitle.map(title := _),
        if (external) Seq(target := "_blank", rel := "noopener noreferrer") else Nil,
        content,
      )
    else span(content)
  }
}
