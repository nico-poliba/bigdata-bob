pandoc ../relazione_finale_primo_progetto_big_data_analytics.md \
  -o ../relazione_finale_primo_progetto_big_data_analytics.pdf \
  --from=gfm+tex_math_dollars \
  --pdf-engine=weasyprint \
  --css=pandoc-pdf.css \
  --toc \
  --number-sections \
  -V lang=it
