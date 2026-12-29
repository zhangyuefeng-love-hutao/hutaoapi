"""Offline bilingual (Chinese default / English toggle) interactive API documentation UI."""

import base64
from functools import lru_cache
from html import escape
import json
from pathlib import Path
import zlib

_CSS_Z = (
    'c-pO4TW{Mo6n@XI5MmUF2g{RWOI9QdSl6a&fpra*^kEqGKuM&`MHV%RuI&l=?>i(VRW~Os+J`tg6nS_qAHQ>`i-0pGD$|V8U`AZx'
    'lQ=ZZ81V!|Lf|>0ISyvn#u4#B6!<8Dne93LdIREaFEC7XBM<v>WyDbqvSYb!vT0<c93x^Yh3p}iS;R-K7WB&v*$@ll1LAowi#8s%'
    '8c~}@$QnB^f;kUn@%74Gxmwb%6CC6C@#2RnVn?&2|Is`RBE}O8@7eM3B4Wv@+996OJg`E-auL|;;`pPz^b8XfMTX7tR0_OX`~nU?'
    'yhrh!65qhg#pNAN88$w?yIfq}g620UPmQ}*AibwCXC))T_!GUw^m0+6yfjP9DG4JKKct-PAs(L)zmg%IhcU|-uVop^`Qyd%z)=CV'
    '9nAwx#5S;P-ztt_W2}Mpf`tW266uozMjH;iH#~TP#aql-)!9m>3vn~$D4{qPSN6(HaJrBIG^`i!e+4-vhHY6d=An*IV1v4nWi&Cg'
    'VNyr)(v*t!WnlYYQ)`7ItpEc;749uc*a0k+qqek-rxChxoW<H&Z0yC-TF=9TmPLk60m<+&ls~3)JCHwN3J<mi+Wy&>f|8RNL)5|e'
    'pe#^~%?OJF#(9V`n&u{jtdv0vuQ9LvHw6_L?x$CR04qbac)&E>ieLk<n#zGvv%>;a&l&2sxiJOP;-p~(&9YV*&1FnYrE@&Hjq9oo'
    ';2`$b*Vm03$}4;5l?Psp;Z`5LKIqiwytZ$d<GtW0>jG$oF<=Ds7O7L-h6%-jvb=mYQp%Ib*hC_)M%bGr4z`Hfbwp9nC|zy1d>O9w'
    'C|qjaPPA4N(TexH1g!<5Dgh9Lyrj~tU}?LhHZj<;Png$+n&Ti&#}yVX3r+zdr)oMU?a?}`Qu^Ij)!5RBjqR`9$RDqe>G_1KC-Cr<'
    '9tp;>2=S_edc_8#9c0<~I#TgEq#`qEsF7!Z<xB$WY5D+1N?^u#TS<+99qzyv&A5&v)Ygt`X~wEWRS%&qwu$o$+$12`UZ}d6vmCb@'
    '2ZY7@@;shkA~4XFCC?u%PjNp~hOIfwjPrdmv+icb8D>WM_0$<3*xa#o$qJnJ{F4YnDHKgbD_vhCd)IHb7$sFF$nIHQpRK%g<oTcL'
    'r=@GsdI+out80FTJz1e*R(&Uo*G@%D2)5HXlINLZP&c<UNuauoDyctFNLO=hn+ivpp4GP=oB<o|p@D&XWRQ^t!S$XKGz9HLq_}4X'
    '=}l57!|l29q)n2tO||E++R5{NJz{VF=~5>XonaxQg>by3p5;oVY-j#@bKkFI8{)JDWM;2jFJ3>wyxR|VqlvQptS9Q`R89QYpI3LG'
    '^*r6Bs-16N-oJX=pK9ay^WL7b^5R&ke0}rV&HYV(s%l=Fsk*n7Q{Udae7%7GA8zm8efa(Ee3725Bj~n$ou&ebtv)FP?Pzui_SD?5'
    'oGCI~+`V}Z&*mRE-Dij|UO^pa87dd;j8UZ=Fxyn~1iO~|T{Z3)MpalbuU;WonnKg|Ojk2eqq^{!XqF}`Q(OD=-s(2c<FZ<ZV$jJ$'
    '-5xeiZadgyMq-kvLs0XEVmV{9Rg|&#0cNF~ChedULiq#n+`)*zvNr5@IdBKz2K==R^5ezNJDgB-_4&5odk}(orB$BQ@+f-)b{vBF'
    't9Z;A)M~BL*siMq)ef`X<7HSyD9(~<K#7)8s9qTvig4DifluEIo&iyRt8*yk_}?Cc;chu^O`>_R7mHeuD-g%1ku_CT_4N&IR{aju'
    '`tn|)AwLy3xSYC1@AOU_*KVgVY@Peo|0PZZ{^^p?3}61;7LQG9;fT{4+e&fDaFC#Ki<3dAXm@BrqS$|{LvOF7UXE2_plk>lqpWX}'
    'Zi$9*?T^-l==tVp@?J7=Wz!hxSI5a~3YcC@TnZbN0~LLgoxK;vEWsvw7<U%xQ%JuBXAkp7y+D2l884|nkMtMG!Dbm?c)Ut~H0dwW'
    'U@v&*7TxXsrdr-EU@T&9oVFZc2m7S?%Hk|t4dpMua?=v2PacxvY9y^B$%Th4gi=*~9Dt=N^x**v0|;RB5U5{M4nUZJ1jVU3-+ZjR'
    '0S(j@>suJo8{kZ}lK%s`(&lI'
)

@lru_cache(maxsize=1)
def _assets() -> tuple[str, str]:
    css = zlib.decompress(base64.b85decode(_CSS_Z)).decode("utf-8")
    js = Path(__file__).with_name("_docs_ui.js").read_text(encoding="utf-8")
    return css, js


def render_docs_html(title: str, schema_url: str, language: str = "zh-CN") -> bytes:
    """Return a self-contained bilingual interactive API docs page."""
    css, js = _assets()
    safe_title = json.dumps(title).replace("<", "\\u003c")
    safe_url = json.dumps(schema_url).replace("<", "\\u003c")
    safe_language = json.dumps(language)
    page_title = "接口文档" if language == "zh-CN" else "API Docs"
    html = (
        f"<!doctype html>\n<html lang=\"{language}\">\n<head>\n"
        f"<meta charset=\"utf-8\">\n<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n"
        f"<title>{escape(title)} - {page_title}</title>\n<style>{css}</style>\n</head>\n<body>\n"
        f"<div class=\"wrap\" id=\"app\"></div>\n"
        f"<script>window.__HUTAO_TITLE__={safe_title};window.__HUTAO_SCHEMA_URL__={safe_url};"
        f"window.__HUTAO_DOCS_LANGUAGE__={safe_language};{js}</script>\n"
        f"</body>\n</html>"
    )
    return html.encode("utf-8")
