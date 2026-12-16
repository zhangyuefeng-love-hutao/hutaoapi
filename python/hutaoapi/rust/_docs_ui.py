"""Offline bilingual (Chinese default / English toggle) interactive API documentation UI."""

import base64
from functools import lru_cache
from html import escape
import json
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

_JS_Z = (
    'c-qxGYjfO2a^LwYV4TVX%DW&XJ5@Qp6pE%JrKm@VR4!FCj|6vTcVS`y2*C0oYOCaj?kt~W-<8j2$8i$-PEMS-ES;|uTejr$kFl1b'
    'KKU=CyJrS7cq~O-DOZj@h`>C0dV2ab-Hjb-gh7%Tr;h&Z8DrYm9WjhcoeBDD7?Im%OJ3@;3B%lb>yyFTf7tuoFZVwFgIS|)7Br*K'
    '3(^F-@89`vK0@?`5ewYNgPybSG<)upvHzd1?Z5e|=yrQ)=R_Jn_x?AZ-M{<o{>>Zvw_esdXB(-viR%u&`qRU!*B^X)GdIL{gEpT('
    'AGCch>4^4(xpAX&u7e2w`ojmef6tNH|LWG@&#!%d<>kHKyube+FT=zBt=oI=zqR-J?*^~`;=$e59LJH1`#!FE_0xy1eyZWK;I1?5'
    'H~|Z=*tmc9#)E5bYW=k2{-56&T>WJK=64U@yU9oVaPRf|cdie9{h1*q4z68)aPP_w_pV8VUE1aS@BVf0`TL@+;lo(m!JVrQ|M`Y!'
    'Y_gWy^V21_4LuL<z7OQc5u9yDZqP*3zj$|W@5=rkU){g;t^^qRz8fWUjKBSI|9`#`?U5V1T|B-0TVL&c@yg)sSN7ihqv#95bFz2u'
    'y^j<D|NWEwTfYaoi77X3=Vrz1;)$@ilYzYd?K_6`4~u8d*lNHFVcf+5AAdTy{_g!dZvju;zx(C=J8#^-_mLWPA@*|vVU4}(Hw|mM'
    'zO}VgZ$VeR7yB$|giY3z&>NjFOxOz^aqPn@*Y<w(UmSX=Kgk9RZhU~us}EcE0yo|{&yom_=9@S7zx$WL>t7Duxjy*jw;7{xV!!>H'
    'hsaF0SFOhj+KL2sK3Ck;2&0`jz#FIDxDG&##)b0>s?%dl&hxxCBS#WRIpkP8xckoDzkR56|IGDL=zZ|Y*Mnc){r<|EI%3~n0S<g?'
    '@ZqO>pWlG<d+_0}9=!48-j$ahd_<CP<-NW4fc$T9$b(;89o+m{gS^=2u&$e}Jh=J6{jaa7bLx39$N9UfgO5MUq(Ak-z@=@zeGBNE'
    'G1X}|ZIE>S>Epc*uMOV(8io6V*K(}vhi-E|MhO_a@zMUb-x_%pGPv=@{_RhGxc7l1c<QD-JkM-bQY47!5jnm`(cEEflf{YJ(T&?C'
    'bo8;81y#Ba*M2^1Bo%rudmgIyko!woZx)`y*t^84R9@EEENMGnCg9YvvICY*LA$K)0N!b*W+c6C7g)FkY9ndH9vw%`2xB94+eKYB'
    'yRa}^(Jh4=EGX)^`G6MVBT^h;SX&+--AkpOi(=ODw(Y!@TZBIa9XE%6t5n?c{H3Vfmf{`5OUrs~&IiFRsx{JJ3~)`#O6^Q2NOiHt'
    'kWfGy&KP{UK1(UJ^T6*6tR=n<(`%;zYY$+g1~wRD2C5t5LWEphrQT@N^KR-sj&7Ty7o!Dlm8wnaPpXvK33?&<2J_GIN^KGT7-Fj>'
    'rMAeQDplGXJXR{SIeMtjX6N$=Xqs%!_Zl0<sE*4h@S5QTNyHkdkop?PMhb+20|fra_G7HW0afWRxt;;+<pmy!MN-yf^0BPV<YP&n'
    '0Xuc^5lCYcb%N4oFSu|ZP22{yWqJ*F1ib}ywnz^pUAE+PSxJ+f<WHo>M*5Q@BR)$>ZGcbbhYi<XOv4y7n$u?Ksg!jsv(ro65H!_l'
    '6BOGj4mEA#@@2!k)G;SVyp~}-g+Adj_N>?v7VkyiT<i}AoyH3AV!BJp?lc3X(L}hYgm@3h;}Y9Wv01bsf#5ah`TpbxcUV!;o{bW0'
    'Wn0D~OD!9=&HHewwP736Glts3^2Q1xupt3}V#Hwy4O>iOI5{gZjvt3bZ6{`t?>3k<w*2(ej5)e8)~*>=gN9nW=F{ec`Lx@OCe4~T'
    'h0lJ9k2Cn##>Y`}6do`3LTVqy_Mbfa(@C?x+*q*@&sHyJASWSrhW;iy&stVOOj<MIFidT-LUane8BtGnA{Mp`(eTtX&?j7f34{Si'
    '8?&?*2gWX(J)g%%IY&Sb8&5x-pUYdP5kNv4H*I0{IB8IOA!W7EiXuP%$%|uSHKI}y`Ce+7W2QaH86A$Q(Tiaw?t!;~HUr9Wum)g2'
    'ux&96{|DsY&vLXfDa4RAqR|Bh!R~kaf;5xF<k?7$<m5<SqiO<&<FkKs{T|Da742b^c3|akMPc4FV?0-&B1anOFzk>rT06pY(V_H$'
    'CMp-u+!>0pUrv~fV|T~#68a0%*)|~zbOCCpR|jlBJMCz2WY6;W%1~HAuPfoeV+9OoJz%~Y?3`^00Q8(e&{-r1gEJtF$RuJEY`JM!'
    '+ax2~IDOkersI5ylFJo<7%mV{r>LEnfSo_GXN;rS$#a?$^l42BIQS?A)exs1Qd7qmos(&Cv^ln1-l!RyE6AH?2@Vhlgn}iO4vTZ3'
    'Z6g@eB-1&JH>+{Yb_bJ&;qD^Yl>jg2Sl97Dn<hH<>r1RmR=@+h!`du1wFB>hrR(;(sN2S?rT{;z51-*w&RGvb@Z175DUExqYG9^d'
    '#5h#xhAwEj+<FOjOt`(S(1?#CljujesX&*&3Jw7v;4`GBS<`cu0MW`lREvd1BhK|n*kzLI3)pW9jBIVgE!R(2^`2>=C$jM(bD=O6'
    'DO=_&`$>~Q-_Rjx5rgZ*V)U*T8MRnpRHlMBKeXOq<iy-LB$pgEns1S3ZS$QfwcgFV^l1ri*~}Wp$OmtNQ*N%PIX&*P>oeR4Okl%B'
    'RL3g4cYXd#Nf;2CLjYjEnF+PR5O$TlIQ-1>s;$5l#laeb$QeK)aG5mcDRHFJi<DYk$&E%eh-*ArKjyUF8oe0CROdPHYIl4#ZNjCr'
    '?FIETj3$mAi?+>~BfH>0h|7~{_l>CpE_!e~bdzM-j6AR~0qdnPc-%7;r!zH%!)K<(I?v6>#hTuxfqiwn18jg%npWp(%29@KWS4g3'
    'blu3ZmIJu)0h!#bbI`a#Y`mKd)ya^jw3v`1us*{};OatCklaqkO)OlgVkDtRH^u2n0g4V<CIJoWGco%q1*$Cf2ZBMpLDzqPqJV%y'
    'jMvEJ71Nl|R}$^mN?^I#K^I@D{PGIm27zS*@HC;)X#%+5nOph*8<yZ^qd?st>ZK>sE&{X^!l>gjG;M8`0kGGmXcp~tT5RCRZf>`n'
    'TlmgQv(K5Sh37VH9@$0Y=nVU&=;1t80K#wH2!Yn<n=@-UOmalaS=8Jxj&j0$yz(9nkrb{@=FAkosT!N;NKBjNOuare#@mX0sP2&n'
    '@^BCt-Uj>NOM@Qc#F)X3VSq@X7a@tp3Q*LeV2$zq0-caj^2{D%{}LsM3yh)bODFWfz{u%>$+8F;zo6Q9SUKh`=rc{x2u0QMnBUZt'
    'ix}afFcn)3uH$C(9UP?gT0Dxxhi4*c_cPr`f2tRe5RdF~O>~@M8{z;^`O0Rlgn7^d#SPxGP)D{@aeHHx`vag-F8g_cjRD1G))Zm;'
    'w)0Zx1s0Ngq%=l4%hKwCG82!7v4Q!a{~s)%hzJt74>o6-ck!dOXHQDg|9C{N+Q$88#qh7MGoOU8OBXpW+sOKhbT0;m!l=8$$?vt`'
    'N}}DD<?OuF*C=jSGmib`vWY;e1T)8jMKL9Jer5`3>&DDg-P7h#Q}CeL8A6vsX9|?juFm>x3DX~-jm}1irC*PHFG0PwOg9NV&cX8?'
    'U5dFTl>v{4H5?qJ!X3M%Xi2vQcdV+}0&rn!=HSXuZ`Vn~3lS*IIX7WeraCCrxorOZ{E}HS&z)VQKNsl#*`>LY@b~%oh54m<csMyf'
    '`#k(Pdv58}*)xmgisJ<hzt_xAfVJ^{<pum2OOZ*Si4*mbj<sueO>il|U8AvmRGhHm{+gsrP2`0@H%e{Z&z}PVtGc&}Q)q^bUKfbs'
    '$cK5K(YuVt)1PS`Oh;XCsZ*ajL)w4^rn)Y2i$kIB<N33m5Qi(>;8sYHY#fPUJ3K{f<d<F}<++wEV9IdISzSGOVQKd4>e8vDh56Oh'
    'nz6~^1onWs$e;^yhCfXN$ZKfQTcLPIc|VEa{n>M;z&oxRBqUk76vPDhHbbsOiAjbBkJgF5T5t*##8y@cnIV@UpdcdV2<S4b+Vnwo'
    'A+V5fRhCgGMK~mu9e0QCv%nPa7qp#7rgBXu+DaM_+c6xGy6r?b5JKS@ND^TBg>Wm+^a7a<23RBqXSn7k@X)8N5w;zNy)6B48jQYO'
    '5O)mlpp?oJ$g5O96L|&)ITCBUE^6<~<155LaJnipD{pl~SdIg^0Wbl?PBbLoPC-LWc~PRH%{y!^iny4F>5lN^L5E-FxN6olY=_06'
    'sjFUPZKgU$^-*==QmJ2u@h$1{qZ*LHT6JIqH)qm>3<zoA*Rq1+V9so6tBR4C*<R!3eq@MmkoP=fW{|_ni?%2+;OVqyoukfprEhQm'
    'bmU-}T<CN8RXNK_SZ*aCX*bbs)tjsl#uUh!2*Loae4UuJq}NbTK8tfF=TFbBUO2z7x{AICSUq5kX>)ZQl;ei5yJDY&kgFZln0Ea6'
    'm*OG14W8iDCa?F>G|b4do(8ymN@ao~=GsL1Wnd_1L>=oM2q!TPa8vaf(oYk$9fU1k<e*g*aLT;$4U0053J}^h^+#>LxO{!xjXB`#'
    'Edu}!Qy8@QI$4<qKWpAIl5-mcR9<1C!K7ZzQ=~g7lEp52i(;j79o;*uIDjbjx)hwxR>5)+K@)ncAjlAk(sZgV5%c+T5x@{4reWyk'
    's5X=s{JD}G%Gy+tL>BGjh@#;jyr|sGZkgBU9KtzT;rG8T+EPt^*DCowpMwW$+N}@*@>)4k6y&1&N|*aDWRST$P<n5|=qf_1E88&7'
    'KYtY5YaqKKO;#cENY>#QFb_JtST{;{#9@na3_5P*KpPC)feJ^KEEJ_d$eR@=N_w-J1FP0enDD#>zqswXXaYySb4+i?+6-xh(B$<G'
    'R>*{hRLLr=eN0`UDoi^~vbCGNyrrZ0Adib`B*;LMW%rueRXxk~yIu4nr0G}XPuz_uPQWXR2)dTjH3CSDELCYOEXA1%!Oba0QsnBg'
    'f=6B>L_7nd9hmxTt&}*sMAaj^I2x{qSZVMxFYQ?7F<?$$ZEUZH8_3(GA<t<;w%j-%0iZV)$NZL#M~N+VU)W{9r|K#!4Sq=g43m3s'
    '1-2Tgj%<Wcz2U}9^gQ^19yiD)=0!7%q~eh$T)K+qVG?8VxoOyL`|MHk3$8>L3`?`kjBcHCts{J9$;I-0NVGx+1=ygQojGeb8yoCH'
    'P6o$3H@E1k9~KU$0}sRqN~7rz)rHc+^BTk<Ky!{rCEckcts+<|5ZCz#oy#a6l$aPd#tjTgOafYAJhAD<R=wWsrC1<Xpn(Pok&P-`'
    '&mw;9*eeIo@<Z0c?TQf;Kba9%K-46KFiC#1e27qUuubt!G9J<WZ>?h9VFG@S3j9?C03+woAwW6O15#$8KzJ8LSm2Y(XNnElj};so'
    '5+saNB)SwS%=P^x;lf9R4XeV3kr!mqKO%%sACVqbl*H7$p-L(p7z!>7vZbc0ibEbE2zh{T3hSX<6Us9on+dTii`ir=4AOeyU1AeQ'
    'p9Mh_(Zcl*+@0>k(eW%`D65Q>AJVUs25CvFdUL*g=^B$8d4NYv$Aq=J6*^vcqe7z<uPg_zARsq-u|Ev5EDL@F^dUzxtod>DQC4Ss'
    'fJ)K<;&^`V=evvXS;T5H&!s<<m!_haiHTt^74rldSkp{cz?egBw#uLsn+iepe#u`Q6W*yD)0e@PEXD`dZV{e5v2&_vVLggzgOCR-'
    'KDl&y0UR}ihO^h<3O~OI0~0HZ5<4FNUGI5*Q<Q02=(TXqn){|0*#S;C=ThZmX601`ldeo6ly%|!!Xm#Skqq&$mWa~vBIm4%5AO>6'
    '@+rHPvu`IT5Mg4S-kSI#LEPVEbP{lMXx&9hJBRVC?^`Bmy=A4{R)84bc+b0yj%6`l3sG{EHYvx&e20{t9#Ztf2Jb;&2}>Q&qIy3<'
    'FATsY6<s3$c*`OeNqPB-lHw^V&0X6)vWqbK7|iAw!VBk5&4pd?sNvi!z|ocwZGI`rtwYqH04wf_BCgu9)aw9yfX1+RdJ*9b2gi?O'
    'C_H&$L}l0vjL~>hJN1ir;C%Ho6m{Bmt|$xp6Lgx6><W_fk005+nDo)_5iM#0YTXmzHWp!(c)&83b4i>P9_~a2Ugw2dnaNTBQ47v*'
    'gS(I=U62lP8Q8u|YZyFpq2((yf7#B*XK{6aC!l0JA`w$;!UrO8Rh3gQ_tI(#;lcznerlr9E^>jgC@ibg;czK9h@V@EpEXp(#`JM&'
    'Lvm9swJTnt1NObpmY8-frLA3$u^X?)fT}}7MLa$~0j4zb{ETDy|4u2ZZKz}B!Rxj93&yCBx9Pt-vYSookLHU<ly%pnL~4wZSXAL9'
    '2j|o52cQEMSxix7`=j^?gE{)*i=(4piE=nf4Es5*fJ16EOX95#L90S2@f)v_9IDQr5aT_XkXQjCNLgge!;+Qi3{^oV61fQK2@pK9'
    'Uvs=Lw2pPjWWEkjVp=>k+;v`67NTIfDxCK<HB(TAG9Rs!;)<C|*m3|m(GR&1%8e_62+TP+-Ii7!NfQqN#~y;%{i+1+E?R|}#I;82'
    ')-*j{s7fz*K3b}M9egG&1((&|gv6=KAvnY}BV6HDcc{;mr2%Xw1j~Tmy-gdI#_Yoq$08O)-(>L*&9rZ^k^{c<su8R#4at+&6fAut'
    'qLd67hUjp&QYIv9hrI0t%*XSv3s3Zzhge?a28OLKKT10o1drO=LSR8mx>8CGLqPs9TaB;v*d){v6pz}3S#_#0>xP@`fRF5kAS8<9'
    'NEIJMpj={urt=oSl}7{sSEeDWf2{|!q&!~P8IHn4@8^}CAX<wUfGuO3p?mD{Pz7X<fxT$-GCKqBaEyy`z4O5J%mQp`h*HII4YNkv'
    'N6VQb5C)A7@K!#~;#ZD1NLmgKaZ>G@W74+|g%1~<96qScG=%VV2!myL0>p{NNu)SfUBl;62<W8Bh9)4DGHjdVrbTwR&8DU08S>|<'
    '?a@tkf`*|LGeyKlR!W5$stzP@H@&tC+Xv0zMe8Ak#KEZ+8D%e7WT3binHx0`qzG=5$}G8Ca053gKsj46IN@qxWp+xXB4|V#m|rri'
    'Rai$^mi%I}zCvf+1{l$l3GP*PRT<ON6>iM5ft^}29LsD9I%>TK)HY#KGYtG4lRm)Ihhfyp0j8#JnhkQ2w>94&8<JAZr&<3g{EN2B'
    '{XT1@2M!1$x8bE|uFdhRH`^(hW$tp#bv(amrLK-<PB_K>khu#@MTs4+5m{tDa56{ga6>0G+hz^8@^)SD`6vjb$dpHtYtj;u#Pk~#'
    'l|mJVPsc7fF^b`$4P2y$zBt+_+vUl{Vx_*)(w+ILZ<FmI?#`hU20Ax~R$p8+D^&(&9;eCgp<*6gqu~;TqoMp2*Lw~8frbRA<A}VL'
    'Sr{8rW$~~;Qhsc!=ld68o`SsSz`D6qUMEc>%I1kq@R87lB0D)@?6tkXct-Z+;mQx6m)CGJM*W|Rd`=4;PdXh-V1T~nN=1ft=r^Uf'
    'tnfQQnbLaFtv#urZ`l0_L%wY099nG=M$Rf;bP=j@U*&CAgHA)M<c2H8O!@LDS+=qy6-uMxnIdz~Wgp{l&d1+*(6lHp2L50{*h?*G'
    '6o<_eG6TX=Gmah`A20gwk6|7$to?t??YP8WiQ6#_P1m&H0V|4CuM`&nsy}KT4AG`l9*y|zkNl{nm$>Ub)phC?QW(E+Ec|CNeSsS^'
    'm=lCsnugC=W>p!Gabt^ts<ecF)(lxII$>y{SW`cKp@|f~%JC+;Q}#<W2vqA}m5?*)fVB<Q@dY%S*3r_uM#?{xh~!$t5vKT%vyRC>'
    '^$QnrDh3WCQ1skfn)x8t*v~Dm3qJj2x7YN-%bQ-4h4zbMm$iHHi(^*UNLgA>Qn38p%Tcp+`H~meV;&q6vP@bCYKd!Uuayy#P^RyI'
    'PxM+X<%#is8FFjOl&nxc5@T`|)JQ=Z;kMmtIqN$qTM#va_?)ch<^B2ig2oH{ZlEE9Ekm%-eII3Dv+hFaKfQv+N*MRuv_k*P;O_QE'
    '%7Hj>qJAQel>g?6F=aeEK3*sk$@l+_)?cm?QK)l~&E-+5D^>g?OU3b@d*Ni)R?U*g2PLVoJc0j0i~!J0`oQY45=9|KDxo0bg1*SR'
    '7L`-kX367)?dhC$xcy~>nVFB{Fg_eM!rj3I6&5YvOW)sll>Oo9%*os!O;c%w;U%kr0Uy#k2bHSASSRhUz_Mat%&1;1cF;DaojBa0'
    'SP<>jip2rili81&I2iY$yPgIL6|sOOe&+^TayLU7O($XTlc3R$k;EHXGADkU2)Kr)aS?h}Jx7H3U%}tM!~'
)


@lru_cache(maxsize=1)
def _assets() -> tuple[str, str]:
    css = zlib.decompress(base64.b85decode(_CSS_Z)).decode("utf-8")
    js = zlib.decompress(base64.b85decode(_JS_Z)).decode("utf-8")
    return css, js


def render_docs_html(title: str, schema_url: str) -> bytes:
    """Return a self-contained bilingual (ZH default / EN toggle) interactive API docs page."""
    css, js = _assets()
    safe_title = json.dumps(title).replace("<", "\\u003c")
    safe_url = json.dumps(schema_url).replace("<", "\\u003c")
    html = (
        f"<!doctype html>\n<html lang=\"zh-CN\">\n<head>\n"
        f"<meta charset=\"utf-8\">\n<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n"
        f"<title>{escape(title)} - 接口文档</title>\n<style>{css}</style>\n</head>\n<body>\n"
        f"<div class=\"wrap\" id=\"app\"></div>\n"
        f"<script>window.__HUTAO_TITLE__={safe_title};window.__HUTAO_SCHEMA_URL__={safe_url};{js}</script>\n"
        f"</body>\n</html>"
    )
    return html.encode("utf-8")
