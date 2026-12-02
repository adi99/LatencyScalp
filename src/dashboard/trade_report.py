"""Build a PDF snapshot of the trades selected for deletion."""

from datetime import datetime, timezone
from io import BytesIO
from xml.sax.saxutils import escape


def trade_pdf(trades, ledger):
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4, landscape
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.platypus import LongTable, Paragraph, SimpleDocTemplate, Spacer, TableStyle

    output = BytesIO()
    document = SimpleDocTemplate(output, pagesize=landscape(A4), leftMargin=30, rightMargin=30,
                                 topMargin=29, bottomMargin=35, title='LatencyScalp removed trades')
    styles = getSampleStyleSheet()
    body = ParagraphStyle('trade-cell', fontSize=8, leading=10)
    heading = ParagraphStyle('trade-heading', parent=body, textColor=colors.white, fontName='Helvetica-Bold')
    headers = ('Executed (UTC)', 'Market / fill ID', 'Mode', 'Side', 'Contracts', 'Exit price (¢)',
               'Exit fees ($)', 'Net P&L ($)', 'Exit reason')
    rows = [[Paragraph(escape(value), heading) for value in headers]]
    for trade in trades:
        stamp = datetime.fromisoformat(trade['time']).astimezone(timezone.utc) if trade.get('time') else None
        values = (stamp.strftime('%Y-%m-%d %H:%M:%S') if stamp else None, trade['ticker'], trade.get('mode'),
                  trade.get('side'), trade.get('quantity'), trade.get('exit_price'), trade.get('exit_fees'),
                  trade.get('net_pnl'), trade.get('reason'))
        row = [Paragraph(escape(str(value)) if value is not None else '-', body) for value in values]
        row[1] = Paragraph(f"{escape(trade['ticker'])}<br/>{escape(trade['id'])}", body)
        rows.append(row)

    table = LongTable(rows, colWidths=[104, 180, 50, 36, 53, 70, 70, 67, 130], repeatRows=1)
    table.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#18243a')),
        ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, colors.HexColor('#eef3f8')]),
        ('VALIGN', (0, 0), (-1, -1), 'TOP'),
        ('TOPPADDING', (0, 0), (-1, -1), 5),
        ('BOTTOMPADDING', (0, 0), (-1, -1), 5),
    ]))

    def footer(canvas, doc):
        canvas.setFillColor(colors.HexColor('#44516a'))
        canvas.setFont('Helvetica', 8)
        canvas.drawString(doc.leftMargin, 18, 'LatencyScalp | Trade history export')
        canvas.drawRightString(doc.pagesize[0] - doc.rightMargin, 18, f'Page {doc.page}')

    created = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
    document.build([Paragraph('Removed trades', styles['Title']),
                    Paragraph(f'{ledger.capitalize()} ledger | {len(trades):,} exit fills | {created}', styles['Normal']),
                    Spacer(1, 12), table], onFirstPage=footer, onLaterPages=footer)
    return output.getvalue()
