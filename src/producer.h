/*
 * producer.h - üretici: her Px:ms'de bir sayı üretip bağlı tampona koyar,
 * tampon doluysa bekler.
 */
#ifndef PRODUCER_H
#define PRODUCER_H

/* arg: worker_t* */
void *producer_thread(void *arg);

#endif /* PRODUCER_H */
