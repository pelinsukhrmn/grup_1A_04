/*
 * consumer.h - tüketici
 * Tampondan alıp Cx:ms kadar "işliyor". B>Cx>A gibi çıkışı varsa aktarıcı olur.
 * safe modda aynı anda tek kilit tutulur, ordered'da iki kilit tampon sırasıyla,
 * nested'da önce giriş sonra çıkış alınır; A>C1>B ile B>C2>A birlikteyse kilitlenir.
 */
#ifndef CONSUMER_H
#define CONSUMER_H

void *consumer_thread(void *arg);

#endif /* CONSUMER_H */
